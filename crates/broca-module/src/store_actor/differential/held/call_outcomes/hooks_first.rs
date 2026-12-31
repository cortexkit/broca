//! Every way a tool's answer takes into the chat, with a hook that masks a key lying across the
//! byte at which the model's text is cut: no way may keep or show a piece of the key.

use std::sync::atomic::AtomicBool;

use broca_core::hooks::HookAnswer;
use broca_core::tool_plane::LateResultRegistration;
use broca_core::UncutResult;
use broca_records::record::{
    FetchOutcome, FrozenDeclaration, FrozenProviderDeclarations, OpaqueJson, ProviderFetch,
};
use cortexkit_role_tool_provider::late_results::{kinds, LateEntry};

use super::super::harness_freeze::{freeze_live, thaw_parked};
use super::*;
use crate::held_slots::{HeldIntake, HeldIntakeDecision, LateNotice, LateSettlement, SlotDelivery};
use crate::late_results_puller::{
    HeldDelivery, HeldDeliveryOutcome, LateAnswer, NoticeOutcome, YieldedCall,
};

mod data;
mod saved;
mod sleeping;

const KEY: &str = "sk-live-0123456789-tail-of-the-key";
/// The pieces a cut could leave of [`KEY`].
const PIECES: [&str; 2] = ["sk-live", "tail-of-the-key"];
const MASK: &str = "[hidden]";
const LIMIT: usize = 51_200;

/// A text of 60,000 bytes with [`KEY`] across byte 51,200.
fn long_text() -> &'static str {
    let start = "x".repeat(LIMIT - 10) + KEY;
    let rest = "y".repeat(60_000 - start.len());
    Box::leak((start + &rest).into_boxed_str())
}

/// How [`Script`] answers when a plan asks it about results.
#[derive(Default)]
pub(crate) struct PostTool {
    /// The texts it was asked about.
    seen: Mutex<Vec<Vec<String>>>,
    /// The operations it answers with instead of masking the key.
    ops: Mutex<Option<Value>>,
    /// While set, it is asked and answers only once `answer_now` is notified.
    stuck: AtomicBool,
    answer_now: Notify,
    asked: Notify,
    /// The data that the provider sends beside the text of each result, which the plan's hook then
    /// reads.
    data: Mutex<Option<Value>>,
    /// The data it was told of, for each result it was asked about.
    told: Mutex<Vec<Option<Value>>>,
    /// The scope under which each post-tool hook was called.
    scopes: Mutex<Vec<Option<broca_protocol::SessionScope>>>,
    /// The data folder in which the whole text of cut results is saved.
    outputs: Mutex<Option<broca_core::saved_output::OutputFolder>>,
}

impl PostTool {
    pub(super) fn data(&self) -> Option<Value> {
        self.data.lock().unwrap().clone()
    }

    pub(super) fn output_folder(&self) -> Option<broca_core::saved_output::OutputFolder> {
        self.outputs.lock().unwrap().clone()
    }

    pub(super) async fn answer(
        &self,
        blocks: Vec<String>,
        data: Option<serde_json::Map<String, Value>>,
        scope: Option<&broca_protocol::SessionScope>,
    ) -> HookAnswer {
        self.told.lock().unwrap().push(data.map(Value::Object));
        self.scopes.lock().unwrap().push(scope.cloned());
        self.seen.lock().unwrap().push(blocks.clone());
        self.asked.notify_one();
        if self.stuck.load(Ordering::SeqCst) {
            self.answer_now.notified().await;
        }
        let ops = self.ops.lock().unwrap().clone().unwrap_or_else(|| {
            let hidden = blocks.iter().enumerate().map(|(at, text)| {
                json!({"op": "replace", "block": at, "value": text.replace(KEY, MASK)})
            });
            hidden.collect()
        });
        HookAnswer::Ops {
            ops: serde_json::from_value(ops).unwrap(),
        }
    }

    fn count(&self) -> usize {
        self.seen.lock().unwrap().len()
    }
}

/// A plan whose hook provider is asked about every result of `read` and may replace it, with its
/// data when `reads_data` is set. `read` can also open the files with the whole text of cut results.
fn masked_plan(reads_data: bool) -> SendPlan {
    let mut subscriptions = json!([{"hook": "post_tool", "tools": ["read"],
        "ops": ["append", "replace"], "on_unavailable": "refuse", "budget_ms": 30_000}]);
    if reads_data {
        subscriptions[0]["ops"] = json!(["append", "replace", "replace_structured"]);
        subscriptions[0]["reads_structured"] = true.into();
    }
    let mut plan = super::super::super::refresh::plan("do work", &["read"], None, None);
    plan["composition"]["providers"][0]["tools"][0]["capabilities"] = json!(["output.read/v1"]);
    plan["senders"] = json!([{"module": "tools", "idle_start": true}]);
    plan["step_transform_items"] = json!([
        {"provider": "hooks", "preset": "default", "params": {}, "subscriptions": subscriptions}
    ]);
    plan["user_grants"] = json!([
        {"module": "hooks", "hook": "post_tool", "tools": ["read"], "ops": ["replace"]}
    ]);
    let mut manifest = super::super::super::refresh::manifest(&plan, "first");
    manifest.fetches.push(ProviderFetch {
        provider: "fixture".into(),
        outcome: FetchOutcome::Answered {
            catalog_digest: "catalog".into(),
            tools: manifest.tools.clone(),
            text: None,
            result_ops: Some(
                [("read".into(), vec!["append".into(), "replace".into()])]
                    .into_iter()
                    .collect(),
            ),
            reply: None,
            declarations_frozen: Some(Box::new(FrozenProviderDeclarations::default())),
            reference_slots: None,
        },
    });
    manifest.declarations = vec![FrozenDeclaration {
        provider: "hooks".into(),
        answer: OpaqueJson::from_json_text(json!({"subscriptions": subscriptions}).to_string())
            .unwrap(),
    }];
    SendPlan {
        identity: "first".into(),
        manifest: Some(Arc::new(manifest)),
        model_check: None,
    }
}

/// Delivers late entries as the module does, with the registry deciding, and keeps the notices.
pub(super) struct Resumer {
    registry: LineageRegistry,
    pub(super) notices: Mutex<Vec<LateNotice>>,
}

#[async_trait]
impl HeldRunResumer for Resumer {
    async fn resume_for_late_result(&self, session: &BindIdentity) -> Result<(), String> {
        self.registry.resume_for_late_result(session).await
    }

    async fn accept_late_result(&self, entry: HeldIntake) -> Result<HeldIntakeDecision, String> {
        self.registry.accept_late_result(entry).await
    }

    async fn settle_late_result(
        &self,
        session: &BindIdentity,
        call_key: &str,
        result: UncutResult,
    ) -> Result<LateSettlement, String> {
        HeldRunResumer::settle_late_result(&self.registry, session, call_key, result).await
    }

    async fn deliver_late_notice(
        &self,
        _: &BindIdentity,
        notice: LateNotice,
    ) -> Result<NoticeOutcome, String> {
        self.notices.lock().unwrap().push(notice);
        Ok(NoticeOutcome::Delivered)
    }
}

/// A side whose tools give `answers`, all asked for in one step, with [`masked_plan`].
pub(super) struct Masked {
    pub(super) side: Side,
    pub(super) resumer: Arc<Resumer>,
    pub(super) delivery: SlotDelivery,
    /// What the provider answers late, a [`long_text`] unless a test says otherwise.
    late: Arc<Mutex<ToolOutput>>,
}

impl Masked {
    async fn new(answers: &[(&'static str, Answer)], for_person: &[&'static str]) -> Self {
        let calls: Vec<_> = answers.iter().map(|(id, _)| (*id, "read")).collect();
        let side = Side::scripted(
            Cipher::None,
            Script::new(answers, &[]),
            vec![calls_step(&calls), text_step("last", "done")],
        )
        .await;
        *side.executor.tools.6.lock().unwrap() = for_person.to_vec();
        Self::over(side)
    }

    pub(super) fn over(side: Side) -> Self {
        let resumer = Arc::new(Resumer {
            registry: side.registry.clone(),
            notices: Mutex::default(),
        });
        let late = Arc::new(Mutex::new(ToolOutput::Text {
            text: long_text().into(),
        }));
        let answer = late.clone();
        let script = side.executor.tools.4.get().unwrap().clone();
        let mapped = move |id: &ToolCallId, _: &LateEntry| {
            Some(UncutResult::from(ToolResult {
                tool_call_id: id.clone(),
                output: answer.lock().unwrap().clone(),
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            }))
            .map(|result| result.with_data(script.post_tool.data()))
        };
        let delivery = SlotDelivery::new(
            side.executor.slots.clone(),
            resumer.clone(),
            Arc::new(mapped),
        );
        Self {
            side,
            resumer,
            delivery,
            late,
        }
    }

    /// The chat as another process finds it when this one ends now.
    pub(super) async fn restarted(&self) -> Self {
        let steps = vec![text_step("last", "done")];
        Self::over(self.side.restarted_with_steps(steps).await)
    }

    async fn send(&self) {
        self.send_with(|_| {}).await;
    }

    async fn send_with(&self, change: impl FnOnce(&mut SubmissionRequest)) {
        self.send_run_with("r1", change).await;
    }

    async fn send_run_with(&self, run_id: &str, change: impl FnOnce(&mut SubmissionRequest)) {
        self.send_run_with_plan(run_id, masked_plan(self.hook().data().is_some()), change)
            .await;
    }

    async fn send_run_with_plan(
        &self,
        run_id: &str,
        plan: SendPlan,
        change: impl FnOnce(&mut SubmissionRequest),
    ) {
        let mut request = planned_request(json!([{"type": "step_count", "n": 9}]));
        change(&mut request);
        request.principal = Some(owner());
        let sent = self
            .side
            .registry
            .route_submission(
                &self.side.key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId(run_id.into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: Some(Box::new(plan)),
                    order: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    }

    fn hook(&self) -> &PostTool {
        &self.side.script().post_tool
    }

    async fn asked(&self) {
        broca_test_support::wait_for("the hook is asked", self.hook().asked.notified(), || {
            "no result reached the hook".into()
        })
        .await;
    }

    pub(super) fn registration(&self, id: &str) -> LateResultRegistration {
        let call_key = self.side.script().sent_key(id);
        LateResultRegistration {
            lineage: call_key.rsplit_once(':').unwrap().0.into(),
            call_key,
            module: "tools".into(),
            bind: self.side.key.clone(),
            scope: None,
            routed: false,
        }
    }

    /// The provider's late answer to the call `id`.
    pub(super) async fn answers_late(&self, id: &str) -> Result<HeldDeliveryOutcome, String> {
        let registration = self.registration(id);
        let entry = late_entry(&registration.call_key);
        self.delivery
            .deliver_outcome(
                &registration,
                &ToolCallId(id.into()),
                crate::late_results_puller::LateAnswer::Matched(&entry),
            )
            .await
    }

    /// Freezes the chat, whose run waits for a held call.
    pub(super) async fn freeze(&self) -> crate::registry::ActorHandle {
        let actor = self.side.registry.actor_for(&self.side.key).await.unwrap();
        freeze_live(&actor).await;
        actor
    }

    /// The late results that were saved while the chat was frozen.
    async fn saved(&self) -> Vec<Arc<broca_session_store::record::HarnessHeldResult>> {
        let records = self.side.records().await.into_iter();
        let saved = records.filter_map(|record| match record {
            Record::HarnessHeldResult(saved) => Some(saved),
            _ => None,
        });
        saved.collect()
    }

    pub(super) async fn completed(&self) {
        broca_test_support::wait_until("the run completes", || async {
            let status = self.side.status().await;
            match status["state"] == "completed" {
                true => Ok(()),
                false => Err(status.to_string()),
            }
        })
        .await;
    }

    /// Everything of the chat that anyone can get at, as text: its files, its records, its reads,
    /// its live events and the requests to the model.
    pub(super) async fn everything(&self) -> String {
        let mut all = String::new();
        read_files(&self.side.dir, &mut all);
        for record in self.side.records().await {
            all.push_str(&format!("{record:?}\n"));
            if let Record::HarnessHeldResult(saved) = &record {
                all.push_str(&serde_json::to_string(&saved.result).unwrap());
            }
        }
        let read = self
            .side
            .registry
            .read(opted_request(
                &self.side.key,
                (None, None),
                (true, true, true),
            ))
            .await
            .unwrap();
        all.push_str(&serde_json::to_string(&read).unwrap());
        all.push_str(&self.side.display(Value::Null).await.to_string());
        // What `session.entries` serves, without the grant that its caller needs.
        let runtime = self.side.registry.store_runtime().unwrap();
        let view = runtime.current_view(&self.side.key).await.unwrap().unwrap();
        match crate::store_entries::all_entries(&view).await {
            Ok(entries) => all.push_str(&serde_json::to_string(&entries).unwrap()),
            // Without a compaction provider the chat doesn't keep who sent a text that went out
            // with a result, and serves no entries.
            Err(error) => assert_eq!(error, "delivered text has no sender"),
        }
        let mut live = Live::of(&self.side).await;
        live.settled().await;
        all.push_str(&format!("{:?}", live.units));
        for call in self.side.executor.provider.inner.calls() {
            all.push_str(&serde_json::to_string(&call.prompt).unwrap());
        }
        for notice in self.resumer.notices.lock().unwrap().iter() {
            all.push_str(&notice.text);
        }
        all
    }

    async fn keeps_no_piece(&self, when: &str) -> String {
        let all = self.everything().await;
        for piece in PIECES {
            assert!(!all.contains(piece), "{when}: found {piece:?}");
        }
        all
    }
}

pub(super) fn read_files(folder: &std::path::Path, all: &mut String) {
    /// Windows refuses to read a range that another handle has locked, as SQLite does with its
    /// `-shm` file while a database is open. The same file is read on the other systems.
    const ERROR_LOCK_VIOLATION: i32 = 33;
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            read_files(&path, all);
            continue;
        }
        match std::fs::read(&path) {
            Ok(bytes) => all.push_str(&String::from_utf8_lossy(&bytes)),
            Err(error) if cfg!(windows) && error.raw_os_error() == Some(ERROR_LOCK_VIOLATION) => {}
            Err(error) => panic!("{}: {error}", path.display()),
        }
    }
}

pub(super) fn late_entry(call_key: &str) -> LateEntry {
    LateEntry::new(
        kinds::RESULT,
        "reserved:broca",
        "ref",
        1,
        "reserved:broca",
        call_key,
        "event-1",
        1,
    )
}

/// An answer, a refusal, the interim content of a call that is handed back, the late result of a
/// held call that is saved while the chat is frozen and taken after the thaw, and the final result
/// of the call that was handed back.
#[tokio::test]
async fn no_path_of_a_result_keeps_a_piece_of_a_key_that_a_hook_takes_out() {
    let long = long_text();
    let masked = Masked::new(
        &[
            ("answered", Answer::Text(long)),
            ("refused", Answer::Refused(long)),
            ("yielded", Answer::Yielded(long)),
            ("held", Answer::Held),
        ],
        &["held"],
    )
    .await;
    masked.send().await;
    masked.side.idle().await;
    assert_eq!(masked.hook().count(), 3);
    let all = masked
        .keeps_no_piece("the batch waits for its held call")
        .await;
    assert!(all.contains(MASK), "the hook's text is what the chat keeps");

    // Saved while the chat is frozen: through the hook and the cut before it is written.
    let actor = masked.freeze().await;
    assert!(matches!(
        masked.answers_late("held").await,
        Ok(HeldDeliveryOutcome::Saved)
    ));
    assert_eq!(masked.hook().count(), 4);
    let saved = masked.saved().await;
    let [saved] = saved.as_slice() else {
        panic!("one late result is saved: {}", saved.len());
    };
    let hooked = saved.hooked.as_ref().expect("the record names its hooks");
    assert_eq!(hooked.reason, None);
    assert!(hooked.hooks.is_some());
    let cut = saved.result.cut.expect("the saved result is cut");
    assert_eq!(cut.bytes_omitted, 60_000 - KEY.len() + MASK.len() - LIMIT);
    masked.keeps_no_piece("the chat is frozen").await;

    // After the thaw the saved result settles its call as it is, without asking the hook again.
    let saved = saved.result.clone();
    masked.side.registry.enable_restart_resumes();
    thaw_parked(&masked.side, &actor).await;
    masked.completed().await;
    assert_eq!(masked.hook().count(), 4);
    let outcomes = masked.side.outcomes().await;
    let held = outcomes
        .iter()
        .find(|outcome| outcome.tool_call_id.0 == "held")
        .unwrap();
    assert!(held.hooks.is_some(), "the outcome keeps the hooks' trace");
    let replies: Vec<ToolResult> = masked
        .side
        .records()
        .await
        .into_iter()
        .filter_map(|record| match record {
            Record::ToolReply(reply) => Some(reply.result),
            _ => None,
        })
        .collect();
    assert_eq!(replies.len(), 4);
    for reply in &replies {
        assert_eq!(reply.cut, Some(cut), "{}", reply.tool_call_id.0);
        assert!(reply.output.model_text().contains(MASK));
    }
    assert_eq!(
        replies.iter().find(|reply| reply.tool_call_id.0 == "held"),
        Some(&saved)
    );

    // The final result of the call that was handed back reaches the chat in a notice.
    let registration = masked.registration("yielded");
    let call = YieldedCall {
        tool_call_id: ToolCallId("yielded".into()),
        tool_name: "read".into(),
    };
    let noticed = masked
        .delivery
        .notice(
            &registration,
            &call,
            crate::late_results_puller::LateAnswer::Matched(&late_entry(&registration.call_key)),
        )
        .await;
    assert!(matches!(noticed, Ok(NoticeOutcome::Delivered)));
    assert_eq!(masked.hook().count(), 5);
    let notice = masked.resumer.notices.lock().unwrap()[0].text.clone();
    assert!(notice.contains(MASK), "{}", &notice[..200]);
    assert!(notice.contains("[The runner cut this result:"));
    masked.keeps_no_piece("the run is over").await;

    // Every hook call had the whole text.
    for blocks in masked.hook().seen.lock().unwrap().iter() {
        assert_eq!(blocks, &[long]);
    }
    assert!(masked.side.registry.stop_and_seal().await);
}

/// The process ends between a late answer and the hook's: nothing of the answer is on disk, and
/// the provider's next delivery of it goes through the hook again.
#[tokio::test]
async fn a_late_result_whose_hook_never_answered_is_asked_about_again_after_a_restart() {
    let masked = Masked::new(&[("held", Answer::Held)], &[]).await;
    masked.send().await;
    masked.side.idle().await;
    masked.hook().stuck.store(true, Ordering::SeqCst);
    let resumed = {
        let delivery = masked.answers_late("held");
        tokio::pin!(delivery);
        tokio::select! {
            outcome = &mut delivery => panic!("the hook has not answered: {:?}", outcome.is_ok()),
            () = masked.asked() => {}
        }
        masked.keeps_no_piece("the hook is asked").await;
        masked.restarted().await
    };
    masked.hook().stuck.store(false, Ordering::SeqCst);
    resumed.keeps_no_piece("after the restart").await;
    assert!(resumed.side.outcomes().await.is_empty());
    assert!(matches!(
        resumed.answers_late("held").await,
        Ok(HeldDeliveryOutcome::Delivered)
    ));
    resumed.completed().await;
    assert_eq!(resumed.hook().count(), 2);
    let all = resumed.keeps_no_piece("the run is over").await;
    assert!(all.contains(MASK));
    assert!(resumed.side.registry.stop_and_seal().await);
}

/// A late result that arrives while another call of its step runs is kept at once, but not before
/// its hook has answered: until then nothing of it is on disk, and the provider keeps its entry.
#[tokio::test]
async fn a_late_result_kept_while_a_sibling_runs_goes_through_its_hook_first() {
    for answers in [true, false] {
        let script = Script::new(
            &[("held", Answer::Held), ("slow", Answer::Text("quick"))],
            &["slow"],
        );
        let steps = vec![
            calls_step(&[("held", "read"), ("slow", "read")]),
            text_step("last", "done"),
        ];
        let side = Side::scripted(Cipher::None, script, steps).await;
        *side.executor.tools.5.lock().unwrap() = Some(LiveHeld {
            slots: side.executor.slots.clone(),
            sibling: RunCut::default(),
        });
        let masked = Masked::over(side);
        masked.hook().stuck.store(!answers, Ordering::SeqCst);
        masked.send().await;
        masked.side.script().all_sent(&["held", "slow"]).await;
        broca_test_support::wait_until("the provider holds its call", || async {
            let status = masked.side.status().await;
            match status["held_calls"].is_array() {
                true => Ok(()),
                false => Err(status.to_string()),
            }
        })
        .await;
        let chat = if answers {
            assert!(matches!(
                masked.answers_late("held").await,
                Ok(HeldDeliveryOutcome::Delivered)
            ));
            let all = masked.keeps_no_piece("the sibling still runs").await;
            assert!(all.contains(MASK));
            masked.side.script().let_answer("slow");
            masked.completed().await;
            None
        } else {
            let delivery = masked.answers_late("held");
            tokio::pin!(delivery);
            tokio::select! {
                outcome = &mut delivery => panic!("the hook has not answered: {:?}", outcome.is_ok()),
                () = masked.asked() => {}
            }
            masked.keeps_no_piece("the hook is asked").await;
            assert!(masked.side.outcomes().await.is_empty());
            Some(masked.restarted().await)
        };
        let chat = chat.as_ref().unwrap_or(&masked);
        chat.side.idle().await;
        chat.keeps_no_piece("the run is over").await;
        assert!(chat.side.registry.stop_and_seal().await);
    }
}

/// The process ends between an ordinary answer and the hook's. The provider has no copy to deliver,
/// so the call ends without a known outcome, and it is never sent again.
#[tokio::test]
async fn an_answer_whose_hook_never_answered_ends_unknown_after_a_restart() {
    let masked = Masked::new(&[("answered", Answer::Text(long_text()))], &[]).await;
    masked.hook().stuck.store(true, Ordering::SeqCst);
    masked.send().await;
    masked.asked().await;
    masked.keeps_no_piece("the hook is asked").await;
    let resumed = masked.restarted().await;
    masked.hook().stuck.store(false, Ordering::SeqCst);
    resumed.side.registry.enable_restart_resumes();
    let sweep = resumed
        .side
        .registry
        .recover_store_crash_orphans()
        .await
        .unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    let outcome = broca_test_support::wait_until("the call has an outcome", || async {
        match resumed.side.outcomes().await.first() {
            Some(outcome) => Ok(outcome.outcome),
            None => Err(resumed.side.status().await.to_string()),
        }
    })
    .await;
    assert_eq!(outcome, broca_session_store::record::CallOutcome::Unknown);
    resumed.side.idle().await;
    assert_eq!(resumed.hook().count(), 1);
    // `sent_key` refuses a call that was sent twice.
    resumed.side.script().sent_key("answered");
    resumed.keeps_no_piece("the run is over").await;
    assert!(resumed.side.registry.stop_and_seal().await);
}

/// A picture between two texts stays where it is when a hook adds to the first and replaces the
/// second, and the model gets it.
#[tokio::test]
async fn the_model_gets_a_picture_whose_neighbouring_texts_a_hook_changed() {
    let masked = Masked::new(&[("shot", Answer::Around("one", "two"))], &[]).await;
    *masked.hook().ops.lock().unwrap() = Some(json!([
        {"op": "append", "block": 0, "text": " more"},
        {"op": "replace", "block": 1, "value": "other"},
    ]));
    masked.send().await;
    masked.completed().await;
    assert_eq!(*masked.hook().seen.lock().unwrap(), [["one", "two"]]);
    let calls = masked.side.executor.provider.inner.calls();
    let parts = calls[1]
        .prompt
        .iter()
        .flat_map(|message| &message.content)
        .find_map(|block| match block {
            ContentBlock::ToolResult(result) => match &result.output {
                ToolOutput::Parts { parts } => Some(parts.clone()),
                _ => None,
            },
            _ => None,
        })
        .expect("the request has the result in parts");
    let text = |text: &str| ToolOutputPart::Text { text: text.into() };
    assert_eq!(parts.len(), 3);
    assert_eq!((&parts[0], &parts[2]), (&text("one more"), &text("other")));
    let ToolOutputPart::Media { media } = &parts[1] else {
        panic!("the picture is gone: {:?}", parts[1]);
    };
    assert_eq!(media.byte_size, IMAGE.len() as u64);
    assert!(masked.side.registry.stop_and_seal().await);
}

/// A late result with a picture reaches the hook and the chat as the same result of a call that was
/// answered at once.
#[tokio::test]
async fn a_hook_sees_a_late_result_with_a_picture_like_one_that_came_at_once() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    let answers = [
        ("shot", Answer::Around("one", "two")),
        ("held", Answer::Held),
    ];
    let masked = Masked::new(&answers, &[]).await;
    *masked.hook().ops.lock().unwrap() = Some(json!([
        {"op": "append", "block": 0, "text": " more"},
        {"op": "replace", "block": 1, "value": "other"},
    ]));
    masked.send().await;
    masked.side.idle().await;
    let body = json!({"content": [
        {"text": "one"}, {"data": STANDARD.encode(IMAGE)}, {"text": "two"},
    ]});
    let delivery = SlotDelivery::new(
        masked.side.executor.slots.clone(),
        masked.resumer.clone(),
        Arc::new(move |id: &ToolCallId, _: &LateEntry| {
            Some(super::super::intake::reply_with_pictures(id, &body))
        }),
    );
    let registration = masked.registration("held");
    let entry = late_entry(&registration.call_key);
    let id = ToolCallId("held".into());
    let delivered = delivery
        .deliver_outcome(&registration, &id, LateAnswer::Matched(&entry))
        .await;
    assert!(matches!(delivered, Ok(HeldDeliveryOutcome::Delivered)));
    masked.completed().await;
    let seen = masked.hook().seen.lock().unwrap().clone();
    assert_eq!(seen, [["one", "two"], ["one", "two"]]);
    let records = masked.side.records().await.into_iter();
    let outputs: Vec<ToolOutput> = records
        .filter_map(|record| match record {
            Record::ToolReply(reply) => Some(reply.result.output),
            _ => None,
        })
        .collect();
    assert_eq!(outputs.len(), 2);
    assert_eq!(outputs[0], outputs[1]);
    let ToolOutput::Parts { parts } = &outputs[1] else {
        panic!("the picture is gone: {:?}", outputs[1]);
    };
    assert!(matches!(&parts[1], ToolOutputPart::Media { media }
        if media.byte_size == IMAGE.len() as u64));
    assert!(masked.side.registry.stop_and_seal().await);
}

/// A hook that has to answer and doesn't withholds the result. Then nothing that the provider sent
/// stays, neither its text nor the detail of its refusal, which repeats the text here.
#[tokio::test]
async fn nothing_of_a_withheld_result_is_kept() {
    let long = long_text();
    let masked = Masked::new(
        &[
            ("answered", Answer::Text(long)),
            ("refused", Answer::Refused(long)),
            ("yielded", Answer::Yielded(long)),
        ],
        &[],
    )
    .await;
    // No result has a tenth text, so the hook's answer can't be used and counts as none.
    *masked.hook().ops.lock().unwrap() =
        Some(json!([{"op": "replace", "block": 9, "value": "hidden"}]));
    masked.send().await;
    masked.completed().await;
    assert_eq!(masked.hook().count(), 3);
    masked.keeps_no_piece("the run is over").await;

    let outcomes = masked.side.outcomes().await;
    assert_eq!(outcomes.len(), 3);
    for outcome in &outcomes {
        assert_eq!(outcome.reason.as_deref(), Some("post_tool_unavailable"));
    }
    let refused = outcomes
        .iter()
        .find(|outcome| outcome.tool_call_id.0 == "refused")
        .unwrap();
    let detail = refused.detail.as_ref().unwrap().parse();
    assert_eq!(
        detail,
        json!({"provider": "tools", "refusal": {"tool": "read"}})
    );
    assert!(masked.side.registry.stop_and_seal().await);
}

/// A late result that names a picture this chat never captured, saved while the chat is frozen: the
/// record and the model get words in the picture's place, and the hook gets neither.
#[tokio::test]
async fn a_late_result_is_saved_without_a_picture_the_chat_never_captured() {
    let masked = Masked::new(&[("held", Answer::Held)], &["held"]).await;
    masked.send().await;
    masked.side.idle().await;
    let actor = masked.freeze().await;
    let media = broca_protocol::MediaRef {
        kind: broca_protocol::MediaKind::Image,
        mime: "image/png".into(),
        byte_size: 10,
        sha256: "ab".repeat(32),
        width: Some(1),
        height: Some(1),
    };
    let text = |text: String| ToolOutputPart::Text { text: text.into() };
    let words = broca_protocol::content::media_not_shown_marker(
        &media,
        broca_protocol::MediaMarkerReason::Provenance,
    );
    *masked.late.lock().unwrap() = ToolOutput::Parts {
        parts: vec![
            text(format!("one {KEY}")),
            ToolOutputPart::Media { media },
            text("two".into()),
        ],
    };
    assert!(matches!(
        masked.answers_late("held").await,
        Ok(HeldDeliveryOutcome::Saved)
    ));
    assert_eq!(
        *masked.hook().seen.lock().unwrap(),
        [[format!("one {KEY}"), "two".into()]]
    );
    let kept = ToolOutput::Parts {
        parts: vec![text(format!("one {MASK}")), text(words), text("two".into())],
    };
    assert_eq!(masked.saved().await[0].result.output, kept);

    masked.side.registry.enable_restart_resumes();
    thaw_parked(&masked.side, &actor).await;
    masked.completed().await;
    let calls = masked.side.executor.provider.inner.calls();
    let told = calls
        .last()
        .unwrap()
        .prompt
        .iter()
        .flat_map(|message| &message.content)
        .find_map(|block| match block {
            ContentBlock::ToolResult(result) => Some(result.output.clone()),
            _ => None,
        });
    assert_eq!(told, Some(kept));
    masked.keeps_no_piece("the run is over").await;
    assert!(masked.side.registry.stop_and_seal().await);
}

/// The module stops while the hook of a late result is still being asked. The stop doesn't wait for
/// the hook, and nothing is saved. When the module runs again, the provider delivers the result
/// again and the hook is asked again.
#[tokio::test]
async fn a_stop_does_not_wait_for_a_late_results_hook_and_the_next_start_asks_again() {
    let masked = Masked::new(&[("held", Answer::Held)], &["held"]).await;
    masked.send().await;
    masked.side.idle().await;
    masked.freeze().await;
    masked.hook().stuck.store(true, Ordering::SeqCst);
    let (delivered, stopped) = tokio::join!(masked.answers_late("held"), async {
        masked.asked().await;
        masked.side.registry.stop_and_seal().await
    });
    assert!(
        stopped,
        "the stop waited for the hook until its time was up"
    );
    assert!(delivered.is_err(), "the provider must keep its entry");

    masked.hook().stuck.store(false, Ordering::SeqCst);
    let resumed = masked.restarted().await;
    assert!(resumed.saved().await.is_empty());
    resumed.keeps_no_piece("after the restart").await;
    assert!(matches!(
        resumed.answers_late("held").await,
        Ok(HeldDeliveryOutcome::Saved)
    ));
    assert_eq!(resumed.hook().count(), 2);
    assert!(resumed.saved().await[0]
        .result
        .output
        .model_text()
        .contains(MASK));
    resumed.keeps_no_piece("the result is saved").await;
    assert!(resumed.side.registry.stop_and_seal().await);
}

/// A person stops a frozen chat while the hook of a late result is still being asked. The stop
/// doesn't wait for the hook, and the answer of the call it closed isn't saved after it.
#[tokio::test]
async fn a_frozen_chat_is_stopped_while_the_hook_of_a_late_result_is_asked() {
    let masked = Masked::new(&[("held", Answer::Held)], &["held"]).await;
    masked.send().await;
    masked.side.idle().await;
    masked.freeze().await;
    masked.hook().stuck.store(true, Ordering::SeqCst);
    let (delivered, ()) = tokio::join!(masked.answers_late("held"), async {
        masked.asked().await;
        let side = &masked.side;
        let stop = side.registry.route_cancel(&side.key, RunId("r1".into()));
        let stopped = broca_test_support::wait_for("the stop", stop, String::new).await;
        assert_eq!(stopped.unwrap(), crate::actor::CancelOutcome::Ack);
        broca_test_support::wait_until("the run is stopped", || async {
            let status = side.status().await;
            match status["state"] == "cancelled" {
                true => Ok(()),
                false => Err(status.to_string()),
            }
        })
        .await;
        masked.hook().answer_now.notify_one();
    });
    assert!(delivered.is_err(), "the provider must keep its entry");
    assert!(masked.saved().await.is_empty());
    assert!(masked.side.registry.stop_and_seal().await);
}
