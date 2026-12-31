//! A chat whose freeze answers idle can be exported and left at once, and one that isn't idle
//! can't be left.

use super::*;
use crate::actor::SendOutcome;
use broca_protocol::Delivery;
use cortexkit_role_llm_runner::sealed::{ExportRequest, LeaveRequest};

/// What a chat is in when its freeze is asked for.
#[derive(Debug, Clone, Copy)]
enum State {
    Quiet,
    ViewWaiting,
    CutUnderAView,
    OwnNote,
    ProviderNote,
    ExpiredNote,
    QueuedMessage,
    /// The process finishes its work and leaves, so nothing starts any more.
    QueuedWhileDraining,
    ProviderStartWhileDraining,
}

impl State {
    /// Whether the freeze is idle in the end.
    fn becomes_idle(self) -> bool {
        !matches!(
            self,
            Self::QueuedWhileDraining | Self::ProviderStartWhileDraining
        )
    }
}

async fn order(commands: &Sender, sender: &str, order: serde_json::Value) {
    let sender = broca_protocol::BindPrincipal::Reserved {
        module_id: sender.into(),
    };
    let sent = waiting::send(commands, "note", Delivery::Queue, Some((sender, order))).await;
    assert!(matches!(sent, SendOutcome::Pending { .. }), "{sent:?}");
}

/// Two finished turns, brought into `state`, and the view that some states have.
async fn chat_in(state: State) -> (Module, View) {
    use serde_json::json;
    let mut plan = in_place::compacted("before", &["read"], "plan-1");
    let mut value: serde_json::Value = serde_json::from_str(plan.plan.as_json_text()).unwrap();
    value["senders"] = json!([{"module": "z-compactor", "idle_start": true}]);
    plan.plan = broca_records::record::OpaqueJson::from_json_text(value.to_string()).unwrap();
    let (module, _) = seed_with_plan(text_step("a1", "first reply"), plan).await;
    let view = cut_after(&module.load().await, 2, 1).await;
    if matches!(
        state,
        State::QueuedMessage | State::QueuedWhileDraining | State::ProviderStartWhileDraining
    ) {
        module.registry.begin_accepting_drain(u64::MAX);
    }
    let chat = Serving::open(&module, vec![confirmed(text_step("a3", "done"))]).await;
    let commands = &chat.commands;
    match state {
        State::Quiet => {}
        State::ViewWaiting => accept_view(commands, &view).await,
        State::CutUnderAView => {
            accept_view(commands, &view).await;
            let sent = waiting::send(commands, "third", Delivery::Queue, None).await;
            assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        }
        State::OwnNote => {
            order(
                commands,
                "prefrontal-core",
                json!({"modes": ["tool_result"]}),
            )
            .await;
        }
        State::ProviderNote => {
            order(commands, "z-compactor", json!({"modes": ["tool_result"]})).await;
        }
        State::ExpiredNote => {
            let expires = broca_core::clock::epoch_millis().unwrap() + 1_500;
            let note = json!({"modes": ["tool_result"], "expires_at_ms": expires});
            order(commands, "prefrontal-core", note).await;
            broca_test_support::wait_until("the note's time passes", || async {
                match broca_core::clock::epoch_millis().unwrap() {
                    now if now > expires => Ok(()),
                    now => Err(format!("{now} of {expires}")),
                }
            })
            .await;
        }
        State::QueuedMessage | State::QueuedWhileDraining => {
            let sent = waiting::send(commands, "third", Delivery::Queue, None).await;
            assert!(matches!(sent, SendOutcome::Pending { .. }), "{sent:?}");
        }
        State::ProviderStartWhileDraining => {
            order(commands, "z-compactor", json!({"modes": ["idle_start"]})).await;
        }
    }
    drop(chat.close().await);
    (module, view)
}

/// Exports the chat that `answer` says is idle, and checks what the package says of its parts and
/// of the compaction provider, whose view is `view` if one was applied.
async fn export(module: &Module, answer: FreezeAnswer, view: Option<&View>) {
    let owner = core();
    let mut request = ExportRequest::new(
        "move-one".into(),
        answer.through.as_ref().unwrap().mid.clone(),
        "other-runner".into(),
        "export-one".into(),
    );
    request.sealed = true;
    let scope = broca_protocol::SendScope::Unstamped;
    let registry = &module.registry;
    let exported = registry.export_session(&module.key, Some(&owner), &scope, &request);
    let exported = exported.await.unwrap();
    let page = registry.package_page(Some(&owner), &scope, &exported.package_id, 0, 1 << 20);
    let page = page.await.unwrap();
    assert_eq!(page.next_offset, None);
    let (header, entries) = crate::move_package::tests::decoded(&page.bytes);
    assert_eq!(entries.len() as u64, exported.entries);
    assert_eq!(header["sealed"]["parts"], serde_json::json!(parts(&answer)));
    let mut compaction = serde_json::json!({"provider": "z-compactor", "preset": "default"});
    if let Some(view) = view {
        compaction["view"] = serde_json::to_value(view).unwrap();
    }
    assert_eq!(header["compaction"], compaction);
}

async fn leave(module: &Module) -> Result<(), String> {
    let request = LeaveRequest::new("move-one", "leave-one");
    let scope = broca_protocol::SendScope::Unstamped;
    let owner = core();
    let left = module
        .registry
        .leave_session(&module.key, Some(&owner), &scope, &request);
    left.await.map_err(|error| error.message())
}

#[tokio::test]
async fn the_owner_can_confirm_a_switch_that_the_backup_predates() {
    let (mut module, _) = chat_in(State::Quiet).await;
    assert!(
        leave(&module).await.is_err(),
        "a normal restart isn't a restore"
    );
    mark_restored(&mut module).await;
    let other = broca_protocol::BindPrincipal::Reserved {
        module_id: "z-compactor".into(),
    };
    let scope = broca_protocol::SendScope::Unstamped;
    let request = LeaveRequest::new("move-one", "leave-one");
    assert!(module
        .registry
        .leave_session(&module.key, Some(&other), &scope, &request)
        .await
        .is_err());
    leave(&module).await.unwrap();
    next_process(&mut module, claude(Vec::new())).await;
    leave(&module).await.unwrap();
    let another = LeaveRequest::new("move-two", "leave-two");
    assert!(module
        .registry
        .leave_session(&module.key, Some(&core()), &scope, &another)
        .await
        .is_err());
}

async fn mark_restored(module: &mut Module) {
    let mut session = module.load().await;
    let boundary = broca_session_store::record::RestoreBoundary { at_ms: 123 };
    session
        .append(&[Record::RestoreBoundary(boundary)], true)
        .await
        .unwrap();
    session.close().await.unwrap();
    next_process(module, claude(Vec::new())).await;
}

#[tokio::test]
async fn the_restore_probe_lifts_only_an_untouched_restored_freeze() {
    use broca_protocol::BindPrincipal;
    use serde_json::json;
    async fn read(module: &Module) -> broca_session_store::session::SessionView<LocalBackend> {
        Session::view(
            LocalBackend::new(module.dir.join(broca_records::SESSION_STORAGE_DIR)),
            broca_session_store::backend::SessionAddr(broca_core::session_addr(&module.key)),
            &crate::store_open::triple(&module.key),
            &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
        )
        .await
        .unwrap()
    }
    async fn probe(module: &Module, principal: BindPrincipal) -> serde_json::Value {
        let result = crate::sealed_history::answer(
            &module.registry,
            &module.key,
            Some(&principal),
            &broca_protocol::SendScope::Unstamped,
            None,
            "harness_move.abort",
            &json!({"move_id":"restore:run:agent", "request_key":"restore-abort"}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(module.registry.slot_state(&module.key), None);
        result
    }
    let (mut module, _) = chat_in(State::Quiet).await;
    let before = read(&module).await.next_seq();
    assert_eq!(probe(&module, core()).await, json!({}));
    assert_eq!(read(&module).await.next_seq(), before);
    let chat = Serving::open(&module, Vec::new()).await;
    freeze(&chat.commands, plain("one")).await;
    drop(chat.close().await);
    assert_eq!(probe(&module, core()).await, json!({}));
    mark_restored(&mut module).await;
    let start = read(&module).await.next_seq();
    let stranger = BindPrincipal::Reserved {
        module_id: "z-compactor".into(),
    };
    assert_eq!(probe(&module, stranger).await, json!({}));
    let fence = keys::held_by_another_move(&module);
    assert_eq!(probe(&module, core()).await, json!({}));
    std::fs::remove_file(fence).unwrap();
    assert_eq!(read(&module).await.next_seq(), start);
    // Simulate a process lost after acquiring its writer but before lifting the freeze.
    drop(module.load().await);
    next_process(&mut module, claude(Vec::new())).await;
    assert_eq!(probe(&module, core()).await, json!({"lifted":"frozen"}));
    assert_eq!(probe(&module, core()).await, json!({}));
    let session = read(&module).await;
    let written = session.records_from(start).await.unwrap();
    assert!(
        matches!(&written[..], [(_, Record::WriterOpened(_)), (_, Record::WriterOpened(_)), (_, Record::HarnessThawed(thaw))] if thaw.move_id == "move-one" && thaw.request_key == "restore-abort")
    );
    assert!(session.operations.harness_freeze.is_none());
    drop(session);
    let chat = Serving::open(&module, Vec::new()).await;
    freeze(&chat.commands, plain("two")).await;
    drop(chat.close().await);
    let newer = read(&module).await.next_seq();
    assert_eq!(probe(&module, core()).await, json!({}));
    assert_eq!(read(&module).await.next_seq(), newer);
    mark_restored(&mut module).await;
    let request = LeaveRequest::new("move-two", "leave-two");
    module
        .registry
        .leave_session(
            &module.key,
            Some(&core()),
            &broca_protocol::SendScope::Unstamped,
            &request,
        )
        .await
        .unwrap();
    assert_eq!(probe(&module, core()).await, json!({}));
    assert!(matches!(
        module.registry.check_move(&module.key, true),
        Err(crate::registry::OpenError::SessionLeft)
    ));
}

#[tokio::test]
async fn a_new_freeze_or_a_message_ends_the_restore_exception() {
    let (mut module, _) = chat_in(State::Quiet).await;
    mark_restored(&mut module).await;
    let chat = Serving::open(&module, Vec::new()).await;
    freeze(&chat.commands, sealed("two", None)).await;
    drop(chat.close().await);
    assert!(
        leave(&module).await.is_err(),
        "another switch owns the freeze"
    );
    let chat = Serving::open(&module, Vec::new()).await;
    try_abort(&chat.commands, "two").await.unwrap();
    drop(chat.close().await);
    assert!(
        leave(&module).await.is_err(),
        "the abort changed the session"
    );

    let (mut module, _) = chat_in(State::Quiet).await;
    mark_restored(&mut module).await;
    let chat = Serving::open(&module, Vec::new()).await;
    // This note alone does not make the chat busy. It must still end the exception.
    order(
        &chat.commands,
        "z-compactor",
        serde_json::json!({"modes":["tool_result"]}),
    )
    .await;
    drop(chat.close().await);
    assert!(leave(&module).await.is_err());
}

#[tokio::test]
async fn an_idle_answer_an_export_and_a_leave_agree_in_every_state() {
    for state in [
        State::Quiet,
        State::ViewWaiting,
        State::CutUnderAView,
        State::OwnNote,
        State::ProviderNote,
        State::ExpiredNote,
        State::QueuedMessage,
        State::QueuedWhileDraining,
        State::ProviderStartWhileDraining,
    ] {
        let (mut module, view) = chat_in(state).await;
        if state.becomes_idle() {
            // The next process, where a message that the last one left behind runs.
            let mut executor = claude(vec![confirmed(text_step("a4", "done"))]);
            executor.planes.compaction = Some(Arc::new(in_place::Compactor));
            next_process(&mut module, executor).await;
        }
        let ask = || async {
            let request = MoveRequest::Freeze(sealed("one", Some(1)));
            let answer = module
                .registry
                .route_harness_move(&module.key, coordinator(), request);
            match answer.await.unwrap() {
                MoveAnswer::Freeze(answer) => answer,
                _ => panic!("a freeze is answered as one"),
            }
        };
        if !state.becomes_idle() {
            assert!(!ask().await.idle, "{state:?}");
            assert!(leave(&module).await.is_err(), "{state:?}");
            continue;
        }
        let answer = broca_test_support::wait_until("the frozen chat is idle", || async {
            let answer = ask().await;
            if answer.idle {
                Ok(answer)
            } else {
                Err(format!("{state:?}: {answer:?}"))
            }
        })
        .await;
        let applied = matches!(state, State::ViewWaiting | State::CutUnderAView);
        assert_eq!(!parts(&answer).is_empty(), applied, "{state:?}");
        assert!(answer.sealed.is_some(), "{state:?}");
        export(&module, answer, applied.then_some(&view)).await;
        assert_eq!(leave(&module).await, Ok(()), "{state:?}");
        let again = MoveRequest::Freeze(sealed("one", Some(1)));
        let refused = module
            .registry
            .route_harness_move(&module.key, coordinator(), again);
        assert_eq!(refused.await, Err(MoveRefusal::Left), "{state:?}");
    }
}
