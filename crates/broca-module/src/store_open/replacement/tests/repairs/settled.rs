use super::*;
use broca_protocol::request::{GenerationConfig, ResponseFormat, ToolChoice};
use broca_protocol::RunFinishReason;
use broca_records::floor::RESTORE_BOUNDARY_FEATURE;
use broca_session_loop::Parts;
use broca_session_store::record::{
    ModelStepUsage, PartKind, PartRef as SetupPart, QueuedSend, RestoreBoundary, HOOKS_MANIFEST,
};
use broca_session_store::setup::SetupStore;
use broca_session_store::synthetic::{Runs, Shape};
use serde_json::json;

impl Chat {
    async fn settle(&self) -> (Head, Outcome) {
        let key = Arc::new(plain());
        let mut events = Vec::new();
        let mut progress = |event| {
            events.push(event);
            Ok::<_, Infallible>(())
        };
        let heads = check_heads(
            &self.rig.class,
            std::slice::from_ref(&self.addr),
            &key,
            true,
            &mut progress,
        )
        .unwrap();
        consume_marker(&self.rig.root).unwrap();
        let parts = RootParts::new(&self.rig.class, &self.rig.root, Arc::clone(&key));
        let mut settled = settle_locals(
            &self.rig.root,
            &heads,
            &BTreeMap::new(),
            &key,
            &parts,
            AT,
            &mut progress,
        )
        .await
        .unwrap();
        assert_eq!(
            events,
            [
                Progress::HeadChecked {
                    addr: self.addr.clone()
                },
                Progress::Completed {
                    addr: self.addr.clone()
                }
            ]
        );
        let (head, outcome) = settled.remove(&self.addr).unwrap();
        assert_eq!(head, self.current().0);
        assert!(head
            .features
            .iter()
            .any(|name| name == RESTORE_BOUNDARY_FEATURE));
        (head, outcome)
    }
}

#[tokio::test]
async fn both_kept_and_repaired_versions_need_room_for_writer_head_writes() {
    for repaired in [false, true] {
        let chat = Chat::new().await;
        let old_version = chat.current().1;
        let too_high = Version::MAX - KNOWN_FEATURES.len() as u64;
        let before = chat.view().await.open_log_records().await.unwrap();
        if repaired {
            fs::write(chat.kept(too_high - 1), b"unpublished newer version").unwrap();
        } else {
            let path = chat.rig.head_path(&chat.addr);
            let mut stored = fs::read(&path).unwrap();
            stored[..size_of::<Version>()].copy_from_slice(&too_high.to_le_bytes());
            fs::write(path, stored).unwrap();
        }
        let (result, events) = chat.run().await;
        assert_eq!(result, Err(PrepareError::UnrestorableChat));
        assert_eq!(
            events,
            [Progress::HeadChecked {
                addr: chat.addr.clone()
            }]
        );
        assert_ne!(too_high, old_version);
        assert_eq!(chat.current().1, too_high);
        assert_eq!(chat.view().await.open_log_records().await.unwrap(), before);
    }
}

#[tokio::test]
async fn an_accepted_torn_tail_is_cut_by_load_not_reported_as_a_restore_cut() {
    for mode in ["kept", "format", "rollback"] {
        let chat = Chat::new().await;
        let mut writer = chat.load().await;
        write_message(&mut writer, "a", "original message").await;
        let entries = writer.entries(1, 16).await.unwrap();
        let (selected_log, complete) = writer.open_log();
        let (_, selected_version) = chat.current();
        if mode == "rollback" {
            let current_log = writer.seal(None, 5).await.unwrap().change;
            write_message(&mut writer, "b", "removed by rollback").await;
            writer.close().await.unwrap();
            remove_sealed_ledger(&chat, current_log);
        } else {
            writer
                .append(&[steer(vec![text("torn batch")])], false)
                .await
                .unwrap();
            drop(writer);
            if mode == "format" {
                chat.rig.change_head(&chat.addr, &plain(), |head, _| {
                    head.features.push(ROUTING_ADMISSION_FEATURE.into());
                    head.features.sort_unstable();
                });
            }
        }
        let physical = complete + 1;
        truncate(&chat.log(selected_log), physical);

        let (_, outcome) = chat.settle().await;
        match (mode, outcome) {
            ("kept", Outcome::Kept { repair: None }) => {}
            (
                "format",
                Outcome::Kept {
                    repair: Some(report),
                },
            ) => {
                assert_eq!(report.before, report.after);
                assert_eq!(report.written, None);
                assert_eq!(report.cut, None);
                assert_eq!(report.after.open_log_len, physical);
            }
            ("rollback", Outcome::Repaired(report)) => {
                assert_eq!(report.to, selected_version);
                assert_eq!(report.cut, None);
                assert_eq!(report.after.open_log_len, physical);
            }
            _ => panic!("unexpected outcome for {mode}: {outcome:?}"),
        }
        let view = chat.view().await;
        assert_eq!(view.open_log().0, selected_log);
        assert_eq!(view.entries(1, 16).await.unwrap(), entries);
        assert_eq!(
            view.ledger_tail_until(|_| true).await.unwrap()[0].1,
            Record::RestoreBoundary(RestoreBoundary { at_ms: AT })
        );
        assert!(chat.cuts().is_empty());
    }
}

fn hook_choices() -> serde_json::Value {
    let subscriptions = json!([{"hook":"post_tool", "tools":["read_file"], "ops":["append"], "on_unavailable":"refuse", "budget_ms":500}]);
    let plan = json!({"step_transform_items": [{"provider":"hook-fixture", "preset":"default", "params":{}, "subscriptions":subscriptions}]});
    let answer = json!({"subscriptions":subscriptions});
    json!({ (HOOKS_MANIFEST): {
        "parts": [], "rest": {
            "plan": plan.to_string(),
            "plan_identity":"fixture", "composition_digest":"fixture", "fetches":[], "tools":[],
            "system_text":"", "system_digest":"fixture", "join_version":1, "role_versions":{},
            "declarations": [{"provider":"hook-fixture", "answer":answer.to_string()}],
        },
    }})
}

pub(in crate::store_open::replacement::tests) async fn store_run_setup(
    backend: &LocalBackend,
    deployment: &DeploymentKey,
) -> Vec<SetupPart> {
    let setup_key = deployment.setup_key_for(deployment.new_sessions()).unwrap();
    let setup = SetupStore::new(backend, &setup_key);
    let (tools, _) = setup.put(PartKind::Tools, b"[]").await.unwrap();
    let format = serde_json::to_value(ResponseFormat::default()).unwrap();
    let (format, _) = broca_session_loop::parts::canonical(&format).unwrap();
    let (format, _) = setup.put(PartKind::ResponseFormat, &format).await.unwrap();
    vec![tools, format]
}

pub(in crate::store_open::replacement::tests) async fn hold_answer(
    session: &mut Session<&LocalBackend>,
    setup: Vec<SetupPart>,
    hook_needed: bool,
) -> ToolResult {
    let run = "pending-run";
    let mut runs = Runs::new(&Shape::production(6), session.conversation.placed);
    let mut start = runs.start(run);
    let Record::RunStart(open) = &mut start[0][0] else {
        panic!("expected a run start")
    };
    open.setup = setup;
    let mut choices = if hook_needed {
        hook_choices()
    } else {
        json!({})
    };
    choices["config"] = json!({
        "tool_choice": ToolChoice::default(),
        "generation": GenerationConfig::default(),
        "context_epoch": 0,
    });
    open.run_choices = Some(choices);
    for batch in start {
        session.append(&batch, true).await.unwrap();
    }
    let [mut step, mut dispatch, answers]: [Vec<Record>; 3] =
        runs.tool_step(run, 1, 2).try_into().unwrap();
    for record in &mut step {
        if let Record::StepEnd(end) = record {
            end.by_model.push(ModelStepUsage {
                provider: "fixture".into(),
                model: "fixture".into(),
                variant: None,
                usage: end.usage.unwrap(),
            });
        }
    }
    session.append(&step, true).await.unwrap();
    let Some(Record::ToolIntent(intent)) = dispatch.last() else {
        panic!("expected the held intent")
    };
    let held = ToolHeld {
        batch_id: intent.batch_id.clone(),
        tool_call_id: intent.tool_call_id.clone(),
        call_key: intent.call_key.clone().unwrap(),
        module: intent.module_id.clone().unwrap(),
        reason: "waiting".into(),
        detail_digest: None,
        held_at_ms: 6,
        sequential: false,
    };
    let result = ToolResult {
        tool_call_id: held.tool_call_id.clone(),
        output: ToolOutput::Text {
            text: "answer already saved in the backup".into(),
        },
        is_error: false,
        cut: None,
        provider_error_code: None,
        refused: false,
    };
    let saved = Record::HarnessHeldResult(Arc::new(HarnessHeldResult {
        run_id: run.into(),
        batch_id: held.batch_id.clone(),
        tool_call_id: held.tool_call_id.clone(),
        module: held.module.clone(),
        call_key: held.call_key.clone(),
        event_id: "saved-answer".into(),
        result: result.clone(),
        hooked: None,
        media: Vec::new(),
    }));
    dispatch.push(Record::ToolHeld(held));
    session.append(&dispatch, true).await.unwrap();
    session.append(&answers[..2], true).await.unwrap();
    session
        .append(
            &[
                Record::QueuedSend(QueuedSend {
                    wait_for_account: None,
                    replaces_send_id: None,
                    refuse_spend_limit: None,
                    media: vec![],
                    named_speaker: None,
                    kept_notice: None,
                    message_marks: None,
                    submission_id: "pending-send".into(),
                    send_id: None,
                    input: vec![text("discard this queued send")],
                    setup: vec![],
                    written_at_ms: Some(6),
                    ts_ms: None,
                    request: None,
                    receipt: None,
                    delivery: None,
                }),
                Record::Retention(Retention {
                    event: RetentionEvent::Set,
                    at_ms: 6,
                    policy: Some(json!({"idle_ms":60000})),
                }),
                freeze(),
                saved,
            ],
            true,
        )
        .await
        .unwrap();
    result
}

#[tokio::test]
async fn a_frozen_saved_answer_is_placed_unless_a_required_post_tool_hook_is_pending() {
    for hook_needed in [false, true] {
        let rig = Rig::new();
        let bind = bind(&rig, "frozen-answer");
        let key = DeploymentKey::new(1, &[7; 32]);
        let second = DeploymentKey::new(2, &[8; 32]);
        let addr = rig.create(&bind, &key).await;
        let backend = LocalBackend::for_state_root(&rig.class, &rig.root);
        let triple = triple(&bind);
        // The open turn's setup is only present under the other loaded key.
        let setup = store_run_setup(&backend, &second).await;
        key.set_granted(BTreeSet::from([1, 2]));
        assert!(key.install(second));
        let mut writer = Session::load(&backend, addr.clone(), &triple, &key)
            .await
            .unwrap();
        let saved = hold_answer(&mut writer, setup, hook_needed).await;
        writer.close().await.unwrap();
        rig.change_head(&addr, &key, |head, _| head.cold_since_ms = Some(6));
        let key = Arc::new(key);
        let before = Session::view(&backend, addr.clone(), &triple, &key)
            .await
            .unwrap();
        let parts = RootParts::new(&rig.class, &rig.root, Arc::clone(&key));
        let parts: &dyn Parts = parts.for_cipher(before.head().cipher());
        broca_session_loop::run::open_run_facts(&*before, parts)
            .await
            .unwrap();
        if hook_needed {
            let manifest =
                broca_session_loop::plan::latest_hooks_manifest(&before.operations, parts)
                    .unwrap()
                    .unwrap();
            assert!(broca_core::hooks::HookPlan::from_manifest(&manifest)
                .unwrap()
                .asks_post_tool("read_file", None));
        }
        let records = before.open_log_records().await.unwrap();
        let entries = before.entries(1, 16).await.unwrap();
        assert!(before.operations.session_usage.is_some());
        assert!(before.operations.last_send_run.is_some());
        assert!(before.operations.last_cache_send.is_some());
        assert!(before.operations.last_cache_attempt_digest.is_some());
        let mut events = Vec::new();
        let result = prepare(
            &rig.root,
            std::slice::from_ref(&addr),
            Arc::clone(&key),
            AT,
            |event| {
                events.push(event);
                Ok::<_, Infallible>(())
            },
        )
        .await;
        let after = Session::view(&backend, addr.clone(), &triple, &key)
            .await
            .unwrap();
        let final_records = after.open_log_records().await.unwrap();
        assert_eq!(&final_records[..records.len()], records);
        let new = &final_records[records.len()..];
        assert_eq!(
            after.operations.harness_freeze,
            before.operations.harness_freeze
        );
        assert_eq!(
            after.operations.retention_policy,
            before.operations.retention_policy
        );
        assert_eq!(
            after.operations.session_usage,
            before.operations.session_usage
        );
        assert_eq!(after.head().triple, before.head().triple);
        assert_eq!(after.head().cold_since_ms, None);
        if hook_needed {
            assert_eq!(result, Err(PrepareError::UnrestorableChat));
            assert_eq!(events, [Progress::HeadChecked { addr }]);
            assert!(new
                .iter()
                .all(|(_, record)| matches!(record, Record::WriterOpened(_))));
            assert_eq!(after.operations.queue.len(), 1);
            assert_eq!(after.entries(1, 16).await.unwrap(), entries);
        } else {
            assert!(matches!(
                result.unwrap().chats[&addr].outcome,
                Outcome::Kept { .. }
            ));
            assert_eq!(
                events,
                [
                    Progress::HeadChecked { addr: addr.clone() },
                    Progress::Completed { addr }
                ]
            );
            assert!(new.iter().any(|(_, record)| matches!(record, Record::RunEnd(end) if end.reason == RunFinishReason::Interrupted && end.interrupt_reason.as_deref() == Some("restored_from_backup"))));
            assert!(new.iter().any(
                |(_, record)| matches!(record, Record::ToolReply(reply) if reply.result == saved)
            ));
            let final_entries = after.entries(1, 16).await.unwrap();
            let placed = before.conversation.placed as usize;
            assert_eq!(&final_entries[..placed], &entries[..placed]);
            assert!(final_entries[placed..].iter().any(|entry| {
                entry.next.iter().chain(std::iter::once(&entry.message)).any(|message| {
                    message.content.iter().any(|block| matches!(block, ContentBlock::ToolResult(result) if result == &saved))
                })
            }));
            assert!(after.operations.queue.is_empty());
            assert!(after.operations.billing_owed.is_empty());
            assert!(after.operations.last_send_run.is_none());
            assert!(after.operations.last_cache_send.is_none());
            assert!(after.operations.last_cache_attempt_digest.is_none());
        }
    }
}
