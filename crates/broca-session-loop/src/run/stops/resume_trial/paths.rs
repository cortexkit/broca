use super::*;
use crate::parts::MemoryParts;
use crate::shared::{ActorWriter, RunLink};
use broca_core::tool_plane::ToolPlaneError;
use broca_core::{provider::StubProvider, RunControl, RunRequest};
use broca_session_store::session::Appended;
use std::sync::Mutex;

fn bind() -> BindIdentity {
    let triple = triple();
    BindIdentity::new(&triple.project_root, &triple.harness, &triple.session)
}

fn admission(session: &Session<&MemoryBackend>, provider: &StubProvider) -> Admission {
    let submission = serde_json::from_value(json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}]
    }))
    .unwrap();
    let mut request = RunRequest::from_submission(
        submission,
        RunId(RUN.into()),
        bind(),
        broca_protocol::SubmissionId("trial".into()),
    );
    crate::admit::admission(
        &mut request,
        &RunControl::default(),
        provider,
        &session.operations,
        Some(NOW),
    )
    .unwrap()
}

struct NoExternalCalls;

#[async_trait::async_trait]
impl ApprovalPolicy for NoExternalCalls {
    async fn decide(&self, _: &ToolCall) -> ApprovalResponse {
        panic!("a resume close-out must not ask for approval")
    }
}

#[async_trait::async_trait]
impl ToolPlane for NoExternalCalls {
    async fn batch_started(
        &self,
        _: &BatchCtx,
        _: &[ToolCall],
        _: &ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        panic!("a resume close-out must not start a tool batch")
    }

    async fn dispatch(&self, _: &BatchCtx, _: &ToolCall) -> DispatchResult {
        panic!("a resume close-out must not dispatch a tool")
    }

    async fn batch_finished(&self, _: &BatchCtx) -> Result<(), ToolPlaneError> {
        panic!("the fixture has no tool batch to finish")
    }
}

fn seams(provider: &StubProvider) -> Seams<'_, StubProvider, NoExternalCalls> {
    Seams {
        ordered: None,
        steer_yields: None,
        provider,
        tools: &NoExternalCalls,
        bind: bind(),
        out: None,
        cancel: Default::default(),
        stop: Default::default(),
        held: None,
        approval: &NoExternalCalls,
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
    }
}

fn only_resume(records: &[Record]) -> &Resumed {
    let mut resumes = records.iter().filter_map(|record| match record {
        Record::Resumed(resumed) => Some(resumed),
        _ => None,
    });
    let resumed = resumes.next().expect("one resume");
    assert!(resumes.next().is_none());
    resumed
}

fn legacy_resume_body(resumed: &Resumed) -> Vec<u8> {
    use broca_session_store::codec::{put_rep, put_req};
    let mut body = Vec::new();
    put_req(&mut body, 1, false, &resumed.run_id);
    put_req(&mut body, 2, false, &resumed.resumed_from_seq);
    put_req(&mut body, 3, false, &resumed.messages);
    put_req(&mut body, 4, false, &resumed.model_steps);
    put_req(&mut body, 5, false, &resumed.tool_results);
    put_rep(&mut body, 6, false, &resumed.redone);
    put_rep(&mut body, 7, false, &resumed.indeterminate);
    body
}

#[derive(Debug, PartialEq)]
struct Batch {
    first: u64,
    records: Vec<Record>,
    barrier: bool,
}

fn observe_batches(session: &mut Session<&MemoryBackend>) -> Arc<Mutex<Vec<Batch>>> {
    let trace = Arc::new(Mutex::new(Vec::new()));
    let writes = Arc::clone(&trace);
    session.observe_appends(Box::new(move |appended| {
        if let Appended::Records {
            first,
            records,
            durable,
        } = appended
        {
            writes.lock().unwrap().push(Batch {
                first,
                records: records.to_vec(),
                barrier: durable,
            });
        }
    }));
    trace
}

async fn serve_appends<T>(
    session: &mut Session<&MemoryBackend>,
    mut link: RunLink,
    run: impl std::future::Future<Output = T>,
) -> T {
    tokio::select! {
        result = run => result,
        () = async {
            while let Some(request) = link.next().await {
                link.serve(session, request).await;
            }
        } => panic!("the writer closed before returning a result"),
    }
}

async fn restart_batch(
    writer: &mut impl Writer,
    resumed: Resumed,
) -> Result<Vec<Record>, SessionError> {
    let mut batch = Some(vec![Record::Resumed(resumed), restart_pause(RUN, NOW)]);
    let marks_spend_resumes = writer.marks_spend_resumes();
    Writer::append_with(
        writer,
        &mut |_, operations, first| {
            let mut batch = batch.take().expect("one batch");
            name_resumed_from(&mut batch, operations, first, marks_spend_resumes);
            batch
        },
        true,
    )
    .await
}

async fn write_restart_batch(
    session: &mut Session<&MemoryBackend>,
    resumed: Resumed,
    opt_in: bool,
) -> Result<Vec<Record>, SessionError> {
    let (writer, link) = ActorWriter::new(session, None);
    let mut writer = writer.with_spend_resume_marks(opt_in);
    serve_appends(session, link, restart_batch(&mut writer, resumed)).await
}

#[derive(Clone, Copy, Debug)]
enum Path {
    ResumeThenEnd,
    RecordedSubmit,
    RestartPause,
}

async fn run_path(cipher: Cipher, path: Path, opt_in: bool) -> Vec<Batch> {
    let store = MemoryBackend::default();
    let (mut session, mut runs) = started(&store, cipher).await;
    let parts = MemoryParts::default();
    let model = StubProvider::new(vec![]);
    let seams = seams(&model);
    let mut admission = admission(&session, &model);
    if matches!(path, Path::RecordedSubmit) {
        use broca_protocol::structured_output::{
            result, FrozenStructuredOutput, Mode, SchemaDelivery,
        };
        let frozen = FrozenStructuredOutput {
            mode: Mode::SubmitTool,
            name: "result".into(),
            schema_jcs: "{}".into(),
            enforcement: "best_effort".into(),
            reason: None,
            profile: None,
            delivery: SchemaDelivery::Unconstrained,
            instructions_paragraph_break: false,
        };
        Arc::make_mut(&mut admission.render_config)["structured_output"] =
            serde_json::to_value(&frozen).unwrap();
        session.append(&runs.finish(RUN, 1)[0], true).await.unwrap();
        session
            .append(
                &[structured_result(
                    RUN,
                    result(&frozen, true, Some(&json!({})), None, vec![]),
                )],
                true,
            )
            .await
            .unwrap();
    }
    saved_spend_pause(&mut session).await;
    let first = session.next_seq();
    let resolution = run_state(&session).resolution();
    assert_eq!(resolution, Resolution::Paused(PauseReason::SpendLimit));
    let resumed = resumed_record(&session, &resolution);
    assert_eq!(resumed.terminal_batch, None, "constructor must not mark");
    assert!(!names_mark_feature(&session));
    let trace = observe_batches(&mut session);
    let (writer, link) = ActorWriter::new(&session, None);
    let mut writer = writer.with_spend_resume_marks(opt_in);
    let perform = async {
        match path {
            Path::ResumeThenEnd => {
                seams.cancel.cancel();
                let end =
                    scope_end::end_resumed(&mut writer, &parts, &seams, &admission, &resolution)
                        .await
                        .unwrap();
                assert_eq!(end.reason, RunFinishReason::Cancelled);
            }
            Path::RecordedSubmit => {
                let end = submit::finish_recorded(&mut writer, &admission, NOW, Some(&resolution))
                    .await
                    .unwrap()
                    .expect("recorded submit closed");
                assert_eq!(end.reason, RunFinishReason::Completed);
            }
            Path::RestartPause => {
                let err = sealing::seal(
                    &mut writer,
                    &parts,
                    &seams,
                    broca_core::seal::SealCause::CrashOrphan,
                )
                .await
                .unwrap_err();
                assert!(matches!(
                    err,
                    LoopError::Unsupported("sealing a run that wasn't running")
                ));
                assert_eq!(writer.next_seq(), first);
                restart_batch(&mut writer, resumed).await.unwrap();
                assert_eq!(
                    run_state(&writer).resolution(),
                    Resolution::Paused(PauseReason::Restart)
                );
            }
        }
    };
    serve_appends(&mut session, link, perform).await;
    assert!(model.calls().is_empty());
    assert!(!session.unsynced());
    assert_eq!(names_mark_feature(&session), opt_in);
    let batches = std::mem::take(&mut *trace.lock().unwrap());
    let expected = opt_in.then_some(matches!(path, Path::RecordedSubmit));
    let marker = only_resume(&batches[0].records);
    assert_eq!(marker.resumed_from_seq, first - 1);
    assert_eq!(marker.terminal_batch, expected);
    match (path, batches.as_slice()) {
        (Path::ResumeThenEnd, [resume, end]) => {
            assert!(matches!(resume.records.as_slice(), [Record::Resumed(_)]));
            assert!(matches!(end.records.as_slice(), [Record::RunEnd(_)]));
            assert_eq!(resume.first, first);
            assert_eq!(end.first, first + 1);
            assert!(!resume.barrier);
            assert!(end.barrier);
        }
        (Path::RecordedSubmit, [end]) => {
            assert!(matches!(
                end.records.as_slice(),
                [Record::Resumed(_), Record::RunEnd(_)]
            ));
            assert!(end.barrier);
        }
        (Path::RestartPause, [pause]) => {
            assert!(matches!(
                pause.records.as_slice(),
                [Record::Resumed(_), Record::Pause(_)]
            ));
            assert!(pause.barrier);
        }
        _ => panic!("unexpected batches for {path:?}: {batches:?}"),
    }

    session.seal(None, NOW + 1).await.unwrap();
    assert!(session
        .open_log_records()
        .await
        .unwrap()
        .iter()
        .all(|(_, r)| !matches!(r, Record::Resumed(_))));
    drop(session);
    let reopened = Session::view(store.power_loss(), addr(), &triple(), &key(cipher))
        .await
        .unwrap();
    assert_eq!(names_mark_feature(&reopened), opt_in);
    let stored = reopened
        .ledger_record(first)
        .await
        .unwrap()
        .expect("sealed resume");
    assert_eq!(stored, Record::Resumed(marker.clone()));
    if !opt_in {
        assert_eq!(stored.encode_body(), legacy_resume_body(marker));
    }
    batches
}

#[tokio::test]
async fn writer_trial_helper_paths_preserve_batch_boundaries_and_sealed_marks_on_both_ciphers() {
    for cipher in Cipher::ALL {
        for path in [
            Path::ResumeThenEnd,
            Path::RecordedSubmit,
            Path::RestartPause,
        ] {
            let control = run_path(cipher, path, false).await;
            let mut marked = run_path(cipher, path, true).await;
            let Record::Resumed(resumed) = &mut marked[0].records[0] else {
                panic!("resume at the batch start")
            };
            assert!(resumed.terminal_batch.take().is_some());
            assert_eq!(marked, control, "{path:?}, {cipher:?}");
        }
    }
}

#[tokio::test]
async fn restart_seal_marks_the_spending_pause_at_the_append_boundary() {
    let store = MemoryBackend::default();
    let mut session = empty(&store, Cipher::None).await;
    let model = StubProvider::new(vec![]);
    let admission = admission(&session, &model);
    let mut runs = Runs::new(&Shape::production(4), 0);
    for mut batch in runs.start(RUN) {
        if let [Record::RunStart(start)] = batch.as_mut_slice() {
            start.run_choices = Some(json!({"config": {
                "tools": admission.tools,
                "tool_choice": admission.tool_choice,
                "generation": admission.generation,
                "response_format": admission.response_format,
                "context_epoch": 0,
            }}));
        }
        session.append(&batch, true).await.unwrap();
    }
    assert_eq!(run_state(&session).resolution(), Resolution::Resume);
    let parts = MemoryParts::default();
    let seams = seams(&model);
    let (writer, mut link) = ActorWriter::new(&session, None);
    let mut writer = writer.with_spend_resume_marks(true);
    let first = session.next_seq();
    let seal = sealing::seal(
        &mut writer,
        &parts,
        &seams,
        broca_core::seal::SealCause::CrashOrphan,
    );
    let finished = tokio::select! {
        result = seal => result.unwrap(),
        () = async {
            while let Some(request) = link.next().await {
                if matches!(request, crate::shared::Request::Hold { .. }) {
                    // The sealing job saw a running turn. The owner saved a spending pause
                    // before granting the append, so the batch must describe that pause.
                    assert_eq!(session.next_seq(), first);
                    let pause = [Record::Pause(spending_pause())];
                    let seq = session.append(&pause, true).await.unwrap();
                    link.note_own(seq, &pause);
                }
                link.serve(&mut session, request).await;
            }
        } => panic!("the writer closed before sealing completed"),
    };
    assert_eq!(finished.paused, Some(PauseReason::Restart));
    assert!(model.calls().is_empty());
    let saved = Session::view(store.power_loss(), addr(), &triple(), &key(Cipher::None))
        .await
        .unwrap();
    let records = saved.records_from(first).await.unwrap();
    assert!(
        matches!(records.as_slice(), [(_, Record::Pause(spend)), (_, Record::Resumed(_)), (_, Record::Pause(restart))]
        if spend.reason == PauseReason::SpendLimit && restart.reason == PauseReason::Restart)
    );
    let Some(Record::Resumed(resumed)) = saved.ledger_record(first + 1).await.unwrap() else {
        panic!("expected a persisted resume before the restart pause");
    };
    assert_eq!(resumed.resumed_from_seq, first);
    assert_eq!(resumed.terminal_batch, Some(false));
}

async fn placed_close(prefix: &MemoryBackend, reason: RunFinishReason, opt_in: bool) -> Batch {
    let store = prefix.snapshot();
    let mut session = Session::load(&store, addr(), &triple(), &key(Cipher::None))
        .await
        .unwrap();
    let first = session.next_seq();
    let trace = observe_batches(&mut session);
    let model = StubProvider::new(vec![]);
    let facts = crate::entries::RunFacts::of(&admission(&session, &model), false, None);
    let (writer, link) = ActorWriter::new(&session, None);
    let mut writer = writer.with_spend_resume_marks(opt_in);
    let close = end_refused_terminal(
        &mut writer,
        Some(facts),
        RUN,
        RefusedTerminal {
            reason,
            interrupt_reason: None,
            error: None,
            retained_pause: None,
            record_resume: true,
        },
        NOW,
        None,
    );
    let finished = serve_appends(&mut session, link, close).await;
    assert_eq!(
        finished
            .unwrap_or_else(|e| panic!("real Placed batch rejected for {reason:?}: {e:?}"))
            .reason,
        reason
    );
    assert_eq!(names_mark_feature(&session), opt_in);
    let mut written = std::mem::take(&mut *trace.lock().unwrap());
    assert_eq!(written.len(), 1, "expected one placed append");
    let batch = written.pop().unwrap();
    assert!(batch.barrier);
    assert_eq!(batch.first, first);
    let resumed = only_resume(&batch.records);
    assert_eq!(resumed.terminal_batch, opt_in.then_some(true));
    assert_eq!(resumed.resumed_from_seq, first - 1);
    let persisted = session
        .ledger_record(first)
        .await
        .unwrap()
        .expect("placed resume");
    assert_eq!(persisted, Record::Resumed(resumed.clone()));
    if !opt_in {
        assert_eq!(persisted.encode_body(), legacy_resume_body(resumed));
    }
    batch
}

#[tokio::test]
async fn writer_trial_placed_closures_keep_the_mark_and_restate_the_turn_at_its_boundary() {
    use broca_session_store::record::Unanswered as CallUnanswered;
    for (reason, pending) in [
        (RunFinishReason::Cancelled, false),
        (RunFinishReason::Cancelled, true),
        (RunFinishReason::Interrupted, true),
    ] {
        let store = MemoryBackend::default();
        let (mut session, mut runs) = started(&store, Cipher::None).await;
        for mut batch in runs.tool_step(RUN, 1, 1) {
            for record in &mut batch {
                match record {
                    Record::ToolReply(reply) => {
                        reply.result.is_error = true;
                        reply.result.output = ToolOutput::error("interrupted".to_owned());
                    }
                    Record::ToolOutcome(outcome) => {
                        outcome.outcome = CallOutcome::Interrupted;
                        outcome.is_error = true;
                    }
                    Record::TurnFacts(facts) => {
                        Arc::make_mut(facts).calls[0].unanswered =
                            Some(CallUnanswered::Interrupted);
                    }
                    _ => {}
                }
            }
            session.append(&batch, true).await.unwrap();
        }
        assert!(session.conversation.open_tool_turn().is_none());
        let receipt = if pending {
            Some(session.append(&[steer()], true).await.unwrap())
        } else {
            None
        };
        saved_spend_pause(&mut session).await;
        drop(session);
        let before = store.snapshot();
        let control = placed_close(&before, reason, false).await;
        let mut batch = placed_close(&before, reason, true).await;
        let end = batch
            .records
            .iter()
            .position(|r| matches!(r, Record::RunEnd(end) if end.reason == reason))
            .unwrap();
        let trailing = &batch.records[end + 1..];
        let is_cancelled_turn = |r: &Record| {
            matches!(r, Record::TurnFacts(facts)
            if facts.calls.len() == 1 && facts.calls[0].unanswered == Some(CallUnanswered::Cancelled))
        };
        if let Some(receipt) = receipt {
            let input = batch
                .records
                .iter()
                .position(
                    |r| matches!(r, Record::Input(input) if input.receipt_seq == Some(receipt)),
                )
                .unwrap();
            assert!(input < end);
            assert!(!trailing.is_empty());
            assert!(trailing
                .iter()
                .all(|r| matches!(r, Record::EntryFacts(f) if f.run_id.as_deref() == Some(RUN))));
            if reason == RunFinishReason::Cancelled {
                assert!(is_cancelled_turn(&batch.records[input - 1]));
            } else {
                assert!(!batch
                    .records
                    .iter()
                    .any(|r| matches!(r, Record::TurnFacts(_))));
            }
        } else {
            assert_eq!(trailing.len(), 1);
            assert!(is_cancelled_turn(&trailing[0]));
        }
        agreement::assert_agreement(
            &before,
            "real placed closure",
            &batch.records,
            0,
            true,
            Some(true),
        )
        .await;
        for (marked, unmarked) in batch.records.iter_mut().zip(&control.records) {
            match (marked, unmarked) {
                (Record::Resumed(resumed), Record::Resumed(_)) => resumed.terminal_batch = None,
                (Record::EntryFacts(marked), Record::EntryFacts(unmarked)) => {
                    // Reopening gives each writer a different generation for new message ids.
                    Arc::make_mut(marked).mid.clone_from(&unmarked.mid);
                }
                _ => {}
            }
        }
        assert_eq!(
            batch, control,
            "placement differs for {reason:?}, pending={pending}"
        );
    }
}

#[tokio::test]
async fn writer_trial_retained_unsaved_spending_pause_does_not_make_a_close_eligible() {
    for opt_in in [false, true] {
        let store = MemoryBackend::default();
        let (mut session, _) = started(&store, Cipher::None).await;
        assert!(session.operations.run_going);
        let first = session.next_seq();
        let trace = observe_batches(&mut session);
        let (writer, link) = ActorWriter::new(&session, None);
        let mut writer = writer.with_spend_resume_marks(opt_in);
        let close = end_refused_terminal(
            &mut writer,
            None,
            RUN,
            RefusedTerminal {
                reason: RunFinishReason::Interrupted,
                interrupt_reason: None,
                error: None,
                retained_pause: Some(spending_pause()),
                record_resume: true,
            },
            NOW,
            None,
        );
        serve_appends(&mut session, link, close).await.unwrap();
        let written = std::mem::take(&mut *trace.lock().unwrap());
        let [batch] = written.as_slice() else {
            panic!("expected one close: {written:?}")
        };
        assert!(batch.barrier);
        assert_eq!(batch.first, first);
        assert!(
            matches!(batch.records.as_slice(), [Record::Resumed(resumed), Record::Pause(pause), Record::RunEnd(_)]
            if resumed.terminal_batch.is_none() && resumed.resumed_from_seq == first - 1 && pause.reason == PauseReason::SpendLimit)
        );
        assert!(!names_mark_feature(&session));
    }
}

#[tokio::test]
async fn writer_trial_uses_fresh_append_operations_and_overwrites_provisional_values() {
    for replacement in [None, Some(PauseReason::Restart)] {
        let store = MemoryBackend::default();
        let (mut session, _) = started(&store, Cipher::None).await;
        saved_spend_pause(&mut session).await;
        let mut provisional = resumed_record(&session, &run_state(&session).resolution());
        provisional.terminal_batch = Some(true);
        let intervening = replacement.map_or_else(|| resume(RUN), |_| restart_pause(RUN, NOW));
        session.append(&[intervening], true).await.unwrap();
        assert_eq!(session.operations.run_going, replacement.is_none());
        assert_eq!(
            run_state(&session).paused,
            replacement.or(Some(PauseReason::SpendLimit))
        );
        let first = session.next_seq();
        assert_ne!(provisional.resumed_from_seq, first - 1);
        let records = write_restart_batch(&mut session, provisional, true)
            .await
            .unwrap();
        let resumed = only_resume(&records);
        assert_eq!(resumed.resumed_from_seq, first - 1);
        assert_eq!(resumed.terminal_batch, None);
        assert!(!names_mark_feature(&session));
        assert_eq!(
            session.ledger_record(first).await.unwrap(),
            Some(records[0].clone())
        );
    }

    let store = MemoryBackend::default();
    let (mut session, _) = started(&store, Cipher::None).await;
    let stale = resumed_record(&session, &run_state(&session).resolution());
    saved_spend_pause(&mut session).await;
    let first = session.next_seq();
    let operations = session.operations.clone();
    let mark = |writer: &ActorWriter| {
        let mut batch = [resume(RUN)];
        let Record::Resumed(resumed) = &mut batch[0] else {
            unreachable!()
        };
        resumed.terminal_batch = Some(true);
        name_resumed_from(&mut batch, &operations, first, writer.marks_spend_resumes());
        only_resume(&batch).terminal_batch
    };
    let (writer, _) = ActorWriter::new(&session, None);
    let (marked, _) = ActorWriter::new(&session, None);
    assert_eq!(mark(&marked.with_spend_resume_marks(true)), Some(false));
    assert_eq!(mark(&writer), None, "the opt-in belongs to each writer");
    let mut stale = stale;
    stale.terminal_batch = Some(true);
    let records = write_restart_batch(&mut session, stale, true)
        .await
        .unwrap();
    assert_eq!(only_resume(&records).resumed_from_seq, first - 1);
    assert_eq!(only_resume(&records).terminal_batch, Some(false));
    assert_eq!(
        session.ledger_record(first).await.unwrap(),
        Some(records[0].clone())
    );
}

#[tokio::test]
async fn writer_trial_publishes_the_feature_before_the_first_marked_append_only() {
    use broca_session_store::backend::BackendError;
    let store = MemoryBackend::default();
    let (mut session, _) = started(&store, Cipher::None).await;
    saved_spend_pause(&mut session).await;

    store.refuse_features(true);
    let resumed = resumed_record(&session, &run_state(&session).resolution());
    let unmarked = write_restart_batch(&mut session, resumed, false)
        .await
        .unwrap();
    assert_eq!(only_resume(&unmarked).terminal_batch, None);
    assert!(!names_mark_feature(&session));
    store.refuse_features(false);

    saved_spend_pause(&mut session).await;
    let first = session.next_seq();
    let open = session.open_log();
    let head = store.read_head(&addr()).await.unwrap();
    store.refuse_features(true);
    let resumed = resumed_record(&session, &run_state(&session).resolution());
    let refused = write_restart_batch(&mut session, resumed, true).await;
    assert!(
        matches!(refused, Err(SessionError::Backend(BackendError::Io(e))) if e.to_string() == "features refused")
    );
    assert_eq!(session.next_seq(), first);
    assert_eq!(session.open_log(), open);
    assert_eq!(store.read_head(&addr()).await.unwrap(), head);
    store.refuse_features(false);

    // A failed head write leaves no row, even after the backend accepts record-fields/v37.
    store.fail_once(0);
    let resumed = resumed_record(&session, &run_state(&session).resolution());
    let refused = write_restart_batch(&mut session, resumed, true).await;
    assert!(
        matches!(refused, Err(SessionError::Backend(BackendError::Io(e))) if e.to_string() == "failed once")
    );
    assert_eq!(session.next_seq(), first);
    assert_eq!(session.open_log(), open);
    assert_eq!(store.read_head(&addr()).await.unwrap(), head);
    assert!(!session.poisoned());

    let resumed = resumed_record(&session, &run_state(&session).resolution());
    let marked = write_restart_batch(&mut session, resumed, true)
        .await
        .unwrap();
    assert_eq!(only_resume(&marked).terminal_batch, Some(false));
    assert!(names_mark_feature(&session));
    let published = store.read_head(&addr()).await.unwrap();
    assert_ne!(published, head);
    saved_spend_pause(&mut session).await;
    let resumed = resumed_record(&session, &run_state(&session).resolution());
    let marked_again = write_restart_batch(&mut session, resumed, true)
        .await
        .unwrap();
    assert_eq!(only_resume(&marked_again).terminal_batch, Some(false));
    assert_eq!(store.read_head(&addr()).await.unwrap(), published);
}

/// A transport hands over the attempt that a stop cut. It belongs into the chat only when it is of
/// the step the run is in: one of an earlier step was answered and recorded with that step, so
/// recording it again would bill it twice.
#[tokio::test]
async fn a_handed_over_attempt_counts_only_for_the_step_the_run_is_in() {
    let store = MemoryBackend::default();
    let mut session = empty(&store, Cipher::None).await;
    let model = StubProvider::new(vec![]);
    let admission = admission(&session, &model);
    let mut runs = Runs::new(&Shape::production(4), 0);
    for batch in runs.start(RUN).into_iter().chain(runs.tool_step(RUN, 1, 1)) {
        session.append(&batch, true).await.unwrap();
    }
    assert_eq!(run_state(&session).completed_steps, 1);
    let parts = MemoryParts::default();
    for (step_id, counts) in [(1, false), (2, true)] {
        let seal = broca_core::ShutdownSeal::default();
        seal.hand_over(
            StepId(step_id),
            serde_json::from_value(json!({
                "attempt": 0,
                "request_body_len": 10,
                "request_body_sha256": "0".repeat(64),
                "http_status": 200,
                "response_body_len": 0,
                "response_body_sha256": "0".repeat(64),
                "outcome": "sealed_in_flight",
                "ts_ms": NOW,
                "sent_at_ms": NOW,
            }))
            .unwrap(),
        );
        let mut seams = seams(&model);
        seams.shutdown_seal = Some(seal);
        let record = sealing::handed_over_attempt(&session, &parts, &seams, Some(&admission))
            .await
            .unwrap();
        assert_eq!(record.is_some(), counts, "step {step_id}");
    }
}
