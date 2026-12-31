use super::*;
use crate::run::ordered_sends::tests::answer;
use crate::writer::SendRecords;
use broca_session_store::backend::BackendError;
use broca_session_store::record::{PromoteOutcome, SendPromoted};
use std::collections::HashSet;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

mod refusal_mode;

const RUN: &str = "selected-boundary-run";
const NOW: u64 = 10;

fn send(id: &str, send_id: &str, text: &str, written_at: u64) -> Record {
    let Record::QueuedSend(mut send) = queued(id) else {
        unreachable!()
    };
    send.input[0].content = vec![ContentBlock::Text { text: text.into() }];
    send.send_id = Some(send_id.into());
    send.written_at_ms = Some(written_at);
    Record::QueuedSend(send)
}

fn promote(id: &str, send_id: &str) -> Record {
    Record::SendPromoted(SendPromoted {
        request_id: "promote-for-test".into(),
        caller: "reserved:chat".into(),
        send_id: send_id.into(),
        submission_id: Some(id.into()),
        outcome: PromoteOutcome::Promoted,
        reason: None,
        run_id: Some(RUN.into()),
        at_ms: NOW,
    })
}

enum Change {
    None,
    WhileReadingFollower {
        records: Vec<Record>,
        equal_pending: bool,
        after_calls: usize,
    },
    AtHold(Vec<Record>),
    FailFrontLookups(usize),
}

struct Observed {
    records: Vec<Record>,
    previews: Vec<HashSet<String>>,
    prompts: Vec<String>,
    pending: Vec<Pending>,
}

async fn run_boundaries(
    mut session: Session<MemoryBackend>,
    tool_batches: usize,
    mut change: Change,
) -> Observed {
    let config = broca_provider::families::openai_chat_frozen_config("m");
    let mut replies = (0..tool_batches)
        .map(|index| {
            answer(
                ContentBlock::ToolCall(ToolCall {
                    thought_signature: None,
                    provider_state: None,
                    tool_call_id: ToolCallId(format!("carrier-{index}")),
                    tool_name: "read".into(),
                    input: json!({}).into(),
                }),
                FinishReason::ToolCalls,
            )
        })
        .collect::<Vec<_>>();
    replies.push(answer(
        ContentBlock::Text {
            text: "done".into(),
        },
        FinishReason::Stop,
    ));
    let provider =
        StubProvider::new(replies).with_render_config(serde_json::to_value(&config).unwrap());
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let calls = tool_calls.clone();
    let tools = StubToolPlane::new().with_tool("read", move |_| {
        calls.fetch_add(1, Ordering::Relaxed);
        broca_core::stub_plane::StubReply::Output(broca_protocol::ToolOutput::Text {
            text: "carrier result".into(),
        })
    });
    let bind = BindIdentity::new("/project", "test", "session");
    let seams = Seams {
        ordered: None,
        steer_yields: None,
        provider: &provider,
        tools: &tools,
        bind: bind.clone(),
        out: None,
        cancel: Default::default(),
        stop: Default::default(),
        held: None,
        approval: &broca_core::capability::AllowAll,
        hook_plane: None,
        now_ms: &|| NOW,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: None,
        step_progress: None,
        accepting_drain: None,
        model_call_ready: None,
        shutdown_seal: None,
        pause_for_auth_at_start: None,
        account_continue: None,
    };
    let request: SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}],
        "tools": [{"name": "read", "description": "", "input_schema": {"type": "object"}}],
        "policy_allowed": ["read"],
        "stop_when": [{"type": "step_count", "n": 50}],
    }))
    .unwrap();
    let mut request = broca_core::RunRequest::from_submission(
        request,
        RunId(RUN.into()),
        bind,
        broca_protocol::SubmissionId("sub-run".into()),
    );
    let admission = crate::admit::admission(
        &mut request,
        &broca_core::RunControl::default(),
        &provider,
        &session.operations,
        Some(1),
    )
    .unwrap();
    let mut parts = MemoryParts::default();
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut previews = Vec::new();
    let actor = async {
        let mut read_front = false;
        while let Some(request) = link.next().await {
            match (&request, &mut change) {
                (Request::CaughtUp { .. }, _) if session.operations.run.is_some() => {
                    previews.push(
                        guarded_step_steers(&session, Some(&config), Some("default"), NOW).await,
                    );
                }
                (Request::SendRecords { submission_id, .. }, Change::FailFrontLookups(left))
                    if submission_id == FRONT && *left > 0 =>
                {
                    *left -= 1;
                    let Request::SendRecords { reply, .. } = request else {
                        unreachable!()
                    };
                    reply
                        .send(Ok((
                            Vec::new(),
                            SendRecords {
                                names_selected_turn: true,
                                names_refusal_mode: false,
                                records: Err(SessionError::Backend(BackendError::Io(
                                    std::io::Error::other("fixture lookup failure"),
                                ))),
                            },
                        )))
                        .unwrap();
                    continue;
                }
                (Request::SendRecords { submission_id, .. }, _) if submission_id == FRONT => {
                    read_front = true;
                }
                (
                    Request::SendRecords { submission_id, .. },
                    Change::WhileReadingFollower {
                        records,
                        equal_pending,
                        after_calls,
                    },
                ) if submission_id == FOLLOWER
                    && !records.is_empty()
                    && provider.calls().len() == *after_calls =>
                {
                    assert!(read_front, "the old occurrence must already have been read");
                    let before = session
                        .operations
                        .queue
                        .iter()
                        .find(|p| p.submission_id == FRONT)
                        .cloned()
                        .unwrap();
                    let first = session.append(records, true).await.unwrap();
                    link.note_own(first, records);
                    let after = session
                        .operations
                        .queue
                        .iter()
                        .find(|p| p.submission_id == FRONT)
                        .unwrap();
                    if *equal_pending {
                        assert_eq!(&before, after, "different input must not change Pending");
                    }
                    records.clear();
                }
                (Request::Hold { .. }, Change::AtHold(records))
                    if read_front && !records.is_empty() =>
                {
                    let first = session.append(records, true).await.unwrap();
                    link.note_own(first, records);
                    records.clear();
                }
                _ => {}
            }
            link.serve(&mut session, request).await;
        }
    };
    let finished = tokio::select! {
        finished = run(&mut writer, &mut parts, admission, &seams) => finished.unwrap(),
        () = actor => unreachable!("the run still holds its writer"),
    };
    assert_eq!(finished.reason, RunFinishReason::Completed);
    assert_eq!(provider.calls().len(), tool_batches + 1);
    assert_eq!(tool_calls.load(Ordering::Relaxed), tool_batches);
    assert!(
        match change {
            Change::None => true,
            Change::WhileReadingFollower { records, .. } | Change::AtHold(records) =>
                records.is_empty(),
            Change::FailFrontLookups(left) => left == 0,
        },
        "run never reached a scripted boundary action"
    );
    Observed {
        records: session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .map(|(_, record)| record)
            .collect(),
        previews,
        prompts: provider
            .calls()
            .iter()
            .map(|call| serde_json::to_string(&call.prompt).unwrap())
            .collect(),
        pending: session.operations.queue,
    }
}

impl Observed {
    fn deliveries(&self, id: &str) -> Vec<(usize, &Delivery)> {
        let mut steps = 0;
        self.records
            .iter()
            .filter_map(|record| match record {
                Record::StepStart(_) => {
                    steps += 1;
                    None
                }
                Record::Delivery(delivery) if delivery.submission_id == id => {
                    Some((steps, delivery))
                }
                _ => None,
            })
            .collect()
    }

    fn ends(&self, id: &str) -> Vec<usize> {
        self.records
            .iter()
            .enumerate()
            .filter_map(|(index, record)| match record {
                Record::SendEnded(ended) if ended.submission_id == id => Some(index),
                Record::Retraction(retracted)
                    if retracted.submission_id == id && retracted.failure.is_some() =>
                {
                    Some(index)
                }
                _ => None,
            })
            .collect()
    }

    fn assert_held(&self, id: &str) {
        assert!(self.deliveries(id).is_empty());
        assert!(self.ends(id).is_empty());
        assert!(self.previews.iter().all(|steers| !steers.contains(id)));
        assert!(self.pending.iter().any(|entry| entry.submission_id == id));
    }

    fn assert_follower(&self, step_index: usize, tool: bool, carrier: usize) {
        let delivered = self.deliveries(FOLLOWER);
        assert_eq!(delivered.len(), 1, "follower deliveries: {delivered:?}");
        let (steps, delivery) = delivered[0];
        assert_eq!(steps, step_index);
        if tool {
            assert_eq!(delivery.mode, "tool_result");
            assert_eq!(
                delivery.tool_call_id.as_ref().unwrap().0,
                format!("carrier-{carrier}")
            );
            let rides = self
                .records
                .iter()
                .filter_map(|record| match record {
                    Record::ResultAppend(ride) => Some(ride),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(rides.len(), 1);
            assert_eq!(rides[0].send_id.as_deref(), Some("follower-key"));
            assert_eq!(rides[0].text, "\n\nfollower input");
        } else {
            assert_eq!(delivery.mode, "steer");
            assert_eq!(
                appended_text(&delivery.input).as_deref(),
                Some("\n\nfollower input")
            );
            assert!(self.prompts[steps].contains("follower input"));
        }
    }
}

async fn queue_follower(session: &mut Session<MemoryBackend>, tool: bool) {
    let mode = if tool { "tool_result" } else { "steer" };
    session
        .append(
            &[
                order(FOLLOWER, &[mode], None),
                send(FOLLOWER, "follower-key", "follower input", 2),
            ],
            true,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn selected_boundary_held_spend_retry_does_not_expire_or_cut_off_follower() {
    for (marked, expiry) in [(true, None), (false, Some(NOW - 1)), (false, Some(NOW + 1))] {
        for tool in [false, true] {
            let mut session = session().await;
            session
                .append(
                    &[guarded(FRONT, "guard-key", "guard input"), retry(FRONT)],
                    true,
                )
                .await
                .unwrap();
            if !marked {
                // Simulate an unmarked ordered checkpoint entry over the guarded ledger original.
                let front = &mut session.operations.queue[0];
                front.selected_turn = None;
                front.ordered = true;
                front.expires_at_ms = expiry;
                front.waits_for_run = Some(true);
            }
            let front = session.operations.queue[0].clone();
            queue_follower(&mut session, tool).await;
            let observed = run_boundaries(session, usize::from(tool), Change::None).await;
            observed.assert_held(FRONT);
            assert_eq!(observed.pending, [front]);
            observed.assert_follower(usize::from(tool), tool, 0);
            if !tool {
                assert!(observed.previews[0].contains(FOLLOWER));
            }
        }
    }
}

#[tokio::test]
async fn selected_boundary_transient_spend_retry_keeps_cutoff_even_past_expiry() {
    for expiry in [NOW - 1, NOW + 1] {
        for tool in [false, true] {
            let mut session = session().await;
            name_selected_turn(&mut session).await;
            session
                .append(
                    &[
                        order(FRONT, &["idle_start"], Some(expiry)),
                        queued(FRONT),
                        retry(FRONT),
                    ],
                    true,
                )
                .await
                .unwrap();
            queue_follower(&mut session, tool).await;
            let observed = run_boundaries(
                session,
                if tool { 2 } else { 1 },
                Change::FailFrontLookups(if tool { 2 } else { 1 }),
            )
            .await;
            observed.assert_follower(if tool { 2 } else { 1 }, tool, 1);
            assert!(observed.deliveries(FRONT).is_empty());
            let ends = observed.ends(FRONT);
            if expiry < NOW {
                let first_boundary = observed
                    .records
                    .iter()
                    .position(|record| {
                        if tool {
                            matches!(record, Record::BatchEnd(_))
                        } else {
                            matches!(record, Record::StepStart(_))
                        }
                    })
                    .unwrap();
                assert_eq!(ends.len(), 1);
                assert!(
                    ends[0] > first_boundary,
                    "ended without a readable original"
                );
                assert!(observed.pending.is_empty());
            } else {
                assert!(ends.is_empty());
                assert_eq!(observed.pending[0].submission_id, FRONT);
            }
        }
    }
}

#[tokio::test]
async fn selected_boundary_holds_promoted_guard_and_order_without_current_original() {
    let mut session = session().await;
    const ABSENT: &str = "sub-absent";
    session
        .append(
            &[
                guarded(FRONT, "guard-key", "guard input"),
                order(ABSENT, &["steer"], Some(NOW - 1)),
                queued(ABSENT),
                retry(ABSENT),
            ],
            true,
        )
        .await
        .unwrap();
    let absent = session.operations.queue[1].clone();
    session
        .append(&[retract(ABSENT), order(ABSENT, &["steer"], None)], true)
        .await
        .unwrap();
    // The index has an old original and a current order, but no current original.
    session.operations.queue.push(absent);
    session.operations.queue[0].selected_turn = None;
    // Only the checkpoint says the send was promoted; a normal append would refuse the record
    // because it also checks the guard in the indexed original.
    session
        .operations
        .apply(&promote(FRONT, "guard-key"))
        .unwrap();
    queue_follower(&mut session, false).await;
    let observed = run_boundaries(session, 0, Change::None).await;
    observed.assert_held(FRONT);
    observed.assert_held(ABSENT);
    observed.assert_follower(0, false, 0);
    assert!(observed.previews[0].contains(FOLLOWER));
}

#[tokio::test]
async fn selected_boundary_uses_only_the_reused_ids_current_original() {
    for promoted in [false, true] {
        let mut session = session().await;
        let mut records = vec![guarded(FRONT, "guard-key", "guard input"), retract(FRONT)];
        if !promoted {
            records.push(order(FRONT, &["tool_result"], None));
        }
        records.push(send(FRONT, "ordinary-key", "current input", 7));
        if promoted {
            records.push(promote(FRONT, "ordinary-key"));
        }
        session.append(&records, true).await.unwrap();
        // A steer delivery has no send_id field. Check the decoded identity as well as the
        // input and timestamp the real boundary records below.
        let current = session.send_records(FRONT).await.unwrap().records.unwrap();
        let decoded = ordered_send(FRONT, promoted, false, &current, "default")
            .unwrap()
            .ok()
            .unwrap();
        assert_eq!(decoded.send_id, "ordinary-key");
        let observed = run_boundaries(session, usize::from(!promoted), Change::None).await;
        let delivered = observed.deliveries(FRONT);
        assert_eq!(delivered.len(), 1);
        let (steps, delivery) = delivered[0];
        assert_eq!(delivery.written_at_ms, Some(7));
        if promoted {
            assert_eq!(steps, 0);
            assert_eq!(delivery.mode, "steer");
            assert_eq!(
                appended_text(&delivery.input).as_deref(),
                Some("\n\ncurrent input")
            );
        } else {
            assert_eq!(steps, 1);
            assert_eq!(delivery.mode, "tool_result");
            assert_eq!(delivery.appended_text.as_deref(), Some("\n\ncurrent input"));
            let rides = observed
                .records
                .iter()
                .filter_map(|record| match record {
                    Record::ResultAppend(ride) => Some(ride.send_id.as_deref()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(rides, [Some("ordinary-key")]);
        }
        assert_eq!(observed.prompts[steps].matches("current input").count(), 1);
        assert!(observed
            .prompts
            .iter()
            .all(|prompt| !prompt.contains("guard input")));
        assert!(observed.ends(FRONT).is_empty());
        assert!(observed.pending.is_empty());
    }
}

#[derive(Clone, Copy)]
enum StaleAction {
    Deliver,
    Expire,
    Retract,
}

fn malformed_hooks(id: &str) -> Record {
    let Record::QueuedSend(mut send) = send(id, "same-key", "old input", 2) else {
        unreachable!()
    };
    send.receipt = Some(json!({"hooks": {"ops": [], "final": null}}).into());
    Record::QueuedSend(send)
}

#[tokio::test]
async fn selected_boundary_ends_readable_ordinary_entries_when_due() {
    let mut session = session().await;
    name_selected_turn(&mut session).await;
    const EXPIRED: &str = "sub-expired";
    session
        .append(
            &[
                order(FRONT, &["steer"], None),
                malformed_hooks(FRONT),
                order(EXPIRED, &["steer"], Some(NOW - 1)),
                queued(EXPIRED),
            ],
            true,
        )
        .await
        .unwrap();
    queue_follower(&mut session, false).await;
    let observed = run_boundaries(session, 0, Change::None).await;
    assert!(matches!(
        observed.records[observed.ends(FRONT)[0]],
        Record::Retraction(_)
    ));
    assert!(matches!(
        observed.records[observed.ends(EXPIRED)[0]],
        Record::SendEnded(_)
    ));
    assert!(observed.pending.is_empty());
    observed.assert_follower(0, false, 0);
}

async fn replace_during_lookup(action: StaleAction, selected_replacement: bool) {
    let mut session = session().await;
    name_selected_turn(&mut session).await;
    let original = if matches!(action, StaleAction::Retract) {
        malformed_hooks(FRONT)
    } else {
        send(FRONT, "same-key", "old input", 2)
    };
    let expiry = matches!(action, StaleAction::Expire).then_some(NOW - 1);
    session
        .append(&[order(FRONT, &["steer"], expiry), original], true)
        .await
        .unwrap();
    queue_follower(&mut session, false).await;
    let mut records = vec![retract(FRONT)];
    if selected_replacement {
        records.push(guarded(FRONT, "guard-key", "guard input"));
    } else {
        records.push(order(FRONT, &["steer"], None));
        records.push(send(FRONT, "same-key", "replacement input", 2));
    }
    let observed = run_boundaries(
        session,
        1,
        Change::WhileReadingFollower {
            records,
            equal_pending: !selected_replacement && expiry.is_none(),
            after_calls: 0,
        },
    )
    .await;
    observed.assert_follower(0, false, 0);
    assert!(observed
        .prompts
        .iter()
        .all(|prompt| !prompt.contains("old input")));
    assert!(observed.ends(FRONT).is_empty());
    if selected_replacement {
        assert!(observed.deliveries(FRONT).is_empty());
        assert_eq!(observed.pending[0].selected_turn, Some(true));
        assert!(observed
            .prompts
            .iter()
            .all(|prompt| !prompt.contains("guard input")));
    } else {
        let delivered = observed.deliveries(FRONT);
        assert_eq!(delivered.len(), 1);
        assert_eq!(
            delivered[0].0, 1,
            "the replacement must wait until the next step"
        );
        assert_eq!(
            appended_text(&delivered[0].1.input).as_deref(),
            Some("\n\nreplacement input")
        );
        assert!(!observed.prompts[0].contains("replacement input"));
        assert_eq!(observed.prompts[1].matches("replacement input").count(), 1);
        assert!(observed.pending.is_empty());
    }
}

#[tokio::test]
async fn selected_boundary_cannot_act_on_replacements_during_a_lookup() {
    for action in [
        StaleAction::Deliver,
        StaleAction::Expire,
        StaleAction::Retract,
    ] {
        for selected_replacement in [false, true] {
            replace_during_lookup(action, selected_replacement).await;
        }
    }
}

#[tokio::test]
async fn selected_boundary_requeued_ride_waits_for_the_next_carrier() {
    let mut session = session().await;
    name_selected_turn(&mut session).await;
    session
        .append(
            &[
                order(FRONT, &["tool_result"], None),
                send(FRONT, "same-key", "old ride", 2),
            ],
            true,
        )
        .await
        .unwrap();
    queue_follower(&mut session, true).await;
    let observed = run_boundaries(
        session,
        2,
        Change::WhileReadingFollower {
            records: vec![
                retract(FRONT),
                order(FRONT, &["tool_result"], None),
                send(FRONT, "same-key", "replacement ride", 2),
            ],
            equal_pending: true,
            after_calls: 1,
        },
    )
    .await;
    let front = observed.deliveries(FRONT);
    assert_eq!(front.len(), 1);
    assert_eq!(front[0].0, 2);
    assert_eq!(front[0].1.tool_call_id.as_ref().unwrap().0, "carrier-1");
    assert_eq!(
        front[0].1.appended_text.as_deref(),
        Some("\n\nreplacement ride")
    );
    let follower = observed.deliveries(FOLLOWER);
    assert_eq!(follower.len(), 1);
    assert_eq!(follower[0].0, 1);
    assert_eq!(follower[0].1.tool_call_id.as_ref().unwrap().0, "carrier-0");
    assert!(observed
        .prompts
        .iter()
        .all(|prompt| !prompt.contains("old ride")));
    assert!(observed.ends(FRONT).is_empty());
    assert!(observed.pending.is_empty());
}

#[tokio::test]
async fn selected_boundary_defers_an_id_with_an_uncollected_duplicate() {
    async fn queue_duplicate_fixture(session: &mut Session<MemoryBackend>) {
        name_selected_turn(session).await;
        session
            .append(
                &[
                    order(FRONT, &["steer"], None),
                    send(FRONT, "first-key", "original input", 2),
                ],
                true,
            )
            .await
            .unwrap();
    }
    let duplicate = [
        order(FRONT, &["steer"], None),
        send(FRONT, "second-key", "duplicate input", 3),
    ];
    let mut control = session().await;
    queue_duplicate_fixture(&mut control).await;
    control.append(&duplicate, true).await.unwrap();
    assert_eq!(control.operations.queue.len(), 2);
    let control = run_boundaries(control, 0, Change::None).await;
    let stable = control.deliveries(FRONT);
    assert!(
        !stable.is_empty(),
        "the pre-existing duplicate control must deliver"
    );

    let mut raced = session().await;
    queue_duplicate_fixture(&mut raced).await;
    queue_follower(&mut raced, false).await;
    let observed = run_boundaries(
        raced,
        1,
        Change::WhileReadingFollower {
            records: duplicate.to_vec(),
            equal_pending: false,
            after_calls: 0,
        },
    )
    .await;
    observed.assert_follower(0, false, 0);
    assert!(!observed.prompts[0].contains("original input"));
    assert!(!observed.prompts[0].contains("duplicate input"));
    assert!(observed.ends(FRONT).is_empty());
    let raced = observed.deliveries(FRONT);
    assert_eq!(raced.len(), stable.len());
    for ((step, delivered), (_, pre_existing)) in raced.into_iter().zip(stable) {
        assert_eq!(step, 1);
        assert_eq!(delivered.input, pre_existing.input);
        assert_eq!(delivered.written_at_ms, pre_existing.written_at_ms);
    }
    assert!(observed.pending.is_empty());
}

#[tokio::test]
async fn selected_boundary_late_floor_discards_legacy_reads_inside_hold() {
    let mut session = session().await;
    session
        .append(
            &[
                order(FRONT, &["steer"], None),
                send(FRONT, "old-key", "old input", 1),
                retract(FRONT),
                order(FRONT, &["steer"], None),
                send(FRONT, "current-key", "current input", 2),
            ],
            true,
        )
        .await
        .unwrap();
    let observed = run_boundaries(
        session,
        1,
        Change::AtHold(vec![
            guarded("sub-raise", "raise-key", "raise input"),
            retract("sub-raise"),
        ]),
    )
    .await;
    let delivered = observed.deliveries(FRONT);
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].0, 1);
    assert_eq!(
        appended_text(&delivered[0].1.input).as_deref(),
        Some("\n\ncurrent input")
    );
    assert!(!observed.prompts[0].contains("current input"));
    assert_eq!(observed.prompts[1].matches("current input").count(), 1);
    assert!(observed
        .prompts
        .iter()
        .all(|prompt| !prompt.contains("old input")));
}

#[tokio::test]
async fn selected_boundary_promotion_during_hold_is_not_a_removal() {
    let mut session = session().await;
    name_selected_turn(&mut session).await;
    session
        .append(
            &[
                order(FRONT, &["tool_result"], Some(NOW - 1)),
                send(FRONT, "promote-key", "promoted input", 3),
            ],
            true,
        )
        .await
        .unwrap();
    let observed = run_boundaries(
        session,
        0,
        Change::AtHold(vec![promote(FRONT, "promote-key")]),
    )
    .await;
    let delivered = observed.deliveries(FRONT);
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].0, 0);
    assert_eq!(delivered[0].1.mode, "steer");
    assert_eq!(
        appended_text(&delivered[0].1.input).as_deref(),
        Some("\n\npromoted input")
    );
    assert_eq!(observed.prompts[0].matches("promoted input").count(), 1);
    assert!(observed.ends(FRONT).is_empty());
    assert!(observed.pending.is_empty());
}
