//! A chat that goes on in an archive session: its first native run starts, and no number it gives
//! names a part of an imported message too, in the numbering `EntryFacts::tag_base` checkpoints
//! or in the runner's own.

use async_trait::async_trait;
use broca_core::provider::StubProvider;
use broca_core::stub_plane::StubToolPlane;
use broca_protocol::content::{AssistantMessage, ContentBlock, FinishReason, Message, Role};
use broca_protocol::json::Json;
use broca_protocol::{
    BindIdentity, MessageId, NormalizedEvent, ProviderControl, RunFinishReason, RunId,
    SubmissionRequest, Usage,
};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::placement::entry_facts;
use broca_session_store::record::{ImportReceipt, Input, Placement, Record, RunEnd, RunStart};
use broca_session_store::session::{Session, StoredEntry};
use serde_json::{json, Value};

use super::*;
use crate::entries::lifetime_tag_high;
use crate::parts::MemoryParts;

const PLAN_VERSION: u32 = broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION;

fn bind() -> BindIdentity {
    BindIdentity::new("/project", "archive", "s1")
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "archive".into(),
        session: "s1".into(),
    }
}

fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

fn deployment(cipher: Cipher) -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32]).creating(cipher)
}

async fn archive(
    backend: &MemoryBackend,
    cipher: Cipher,
    first: u64,
    tag_before: u64,
) -> Session<&MemoryBackend> {
    let deployment = deployment(cipher);
    Session::create_at_ordinal(
        backend,
        addr(),
        triple(),
        &deployment,
        false,
        first,
        tag_before,
    )
    .await
    .unwrap()
}

async fn reopen(
    session: Session<&MemoryBackend>,
    backend: &'static MemoryBackend,
    cipher: Cipher,
) -> Session<&'static MemoryBackend> {
    session.close().await.unwrap();
    Session::load(backend, addr(), &triple(), &deployment(cipher))
        .await
        .unwrap()
}

/// An imported user row: how many texts it holds, its `tag_base` and its `runner_tag_base`.
type Row = (usize, u64, Option<u64>);

/// Imports `rows` as one seeded run that shows no numbers, on the compaction contract if
/// `contract`, as every import of an archive has to be.
async fn import(session: &mut Session<&MemoryBackend>, rows: &[Row], contract: bool) {
    import_with(session, rows, contract, None).await;
}

/// [`import`], with `display` as the display facts of every row.
async fn import_with(
    session: &mut Session<&MemoryBackend>,
    rows: &[Row],
    contract: bool,
    display: Option<&str>,
) {
    let first = session.conversation.placed + 1;
    let run = format!("import-{first}");
    let config = broca_core::import::import_marker_config("digest", 0);
    let mut records = vec![Record::RunStart(Box::new(RunStart {
        named_speaker: None,
        kept_notice: None,
        run_id: run.clone(),
        model: config.model.clone(),
        setup: Vec::new(),
        renderer_version: 0,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: None,
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: contract.then_some(PLAN_VERSION),
        auth_selection: None,
        run_choices: Some(json!({"config": config})),
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: Some(true),
        refusal_schedule: None,
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
    }))];
    for (ordinal, (texts, tag_base, runner_tag_base)) in (first..).zip(rows) {
        let content = (0..*texts)
            .map(|at| ContentBlock::Text {
                text: format!("text {at}").into(),
            })
            .collect();
        let input = Record::Input(Input {
            run_id: run.clone(),
            placement: Placement::Imported,
            message: Arc::new(Message::new(Role::User, content)),
            written_at_ms: None,
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: Vec::new(),
            media: Vec::new(),
        });
        let mid = format!("source-{ordinal}");
        let mut facts = entry_facts(&input, ordinal, mid, Some(ordinal), *tag_base, false);
        facts.runner_tag_base = *runner_tag_base;
        facts.imported_display = display.map(|text| Box::new(Json::from_text(text).unwrap()));
        records.extend([input, Record::EntryFacts(Arc::new(facts))]);
    }
    records.push(Record::RunEnd(RunEnd {
        run_id: run,
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    }));
    let start = session
        .session_start()
        .map_or(1, |start| start.first_ordinal);
    let ids = (start..first + rows.len() as u64)
        .map(|ordinal| (format!("source-{ordinal}"), ordinal))
        .collect();
    let receipt = ImportReceipt {
        import_id: "import".into(),
        digest: "digest".into(),
        shape: "runner".into(),
        moves: Vec::new(),
        imported_messages: rows.len() as u64,
        dropped_system_messages: 0,
        sealed_move: None,
        move_id: None,
    };
    session
        .append_import(&records, Vec::new(), ids, &receipt)
        .await
        .unwrap();
}

/// A compaction provider that answers Setup ready, takes every notice and never hands over a
/// view.
struct Quiet;

#[async_trait]
impl broca_core::CompactionPlane for Quiet {
    async fn setup(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_core::compaction_provider::setup::SetupRequest,
    ) -> Result<
        broca_core::compaction_provider::setup::SetupAnswer,
        broca_core::CompactionUnavailable,
    > {
        panic!("a session on the current compaction contract never calls the first protocol")
    }

    async fn call_v2(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        method: &str,
        _: Value,
        _: u64,
    ) -> Result<Box<serde_json::value::RawValue>, broca_core::compaction_v2::runtime::CallError>
    {
        let answer = match method {
            "compaction.setup" => json!({"answer": "ready"}),
            "compaction.notice" => json!({"answer": "received"}),
            "compaction.ride" => json!({"answer": "nothing"}),
            other => panic!("unexpected compaction method {other}"),
        };
        Ok(serde_json::value::to_raw_value(&answer).unwrap())
    }
}

fn answer_step(id: &str) -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId(id.into()),
                content: vec![ContentBlock::Text {
                    text: "Done.".into(),
                }],
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage {
                input_tokens: Some(1_000),
                output_tokens: Some(10),
                ..Usage::default()
            },
            finish_reason: FinishReason::Stop,
            retries_used: 0,
        }),
    ]
}

/// Runs `run_id` on `session`: one message and one answer, with part numbers shown, under a plan
/// that names a compaction provider if `contract`.
async fn try_run(
    session: &mut Session<&MemoryBackend>,
    parts: &mut MemoryParts,
    run_id: &str,
    contract: bool,
) -> Result<(), LoopError> {
    let provider = StubProvider::new(vec![answer_step(run_id)]);
    let request: SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "go on"}]}],
        "context_limit": 1_000_000,
    }))
    .unwrap();
    let mut request = broca_core::RunRequest::from_submission(
        request,
        RunId(run_id.into()),
        bind(),
        broca_protocol::SubmissionId(String::new()),
    );
    let mut plan = json!({"render_tags": true});
    if contract {
        plan["compaction_item"] = json!({"provider": "compactor", "preset": "head", "params": {}});
    }
    let manifest = broca_records::record::PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        plan: broca_records::record::OpaqueJson::from_json_text(plan.to_string()).unwrap(),
        plan_identity: "plan-1".into(),
        composition_digest: "composition".into(),
        tools: Default::default(),
        system_text: "You are a careful agent.".into(),
        system_digest: "system".into(),
        join_version: 1,
        role_versions: Default::default(),
        fetches: vec![],
        declarations: vec![],
    };
    let control = broca_core::RunControl {
        cancel: Some(Default::default()),
        manifest: Some(Arc::new(manifest)),
        admitted_context_limit: Some(1_000_000),
        new_log_compaction_plan_version: contract.then_some(PLAN_VERSION),
        ..Default::default()
    };
    let now = || 1_000;
    let admission = crate::admit::admission(
        &mut request,
        &control,
        &provider,
        Writer::operations(&*session),
        Some(now()),
    )
    .unwrap();
    let tools = StubToolPlane::new();
    let seams = Seams {
        ordered: None,
        steer_yields: None,
        provider: &provider,
        tools: &tools,
        bind: bind(),
        out: None,
        cancel: Default::default(),
        stop: Default::default(),
        held: None,
        approval: &broca_core::capability::AllowAll,
        hook_plane: None,
        now_ms: &now,
        session_address: None,
        compaction_plane: contract.then_some(&Quiet as _),
        compaction_session: None,
        compaction_changes: contract,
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
    crate::run::run(session, parts, admission, &seams)
        .await
        .map(drop)
}

async fn holder(session: &Session<&MemoryBackend>, tag: u64) -> [Option<u64>; 2] {
    let ordinal = |entry: Option<StoredEntry>| entry.map(|entry| entry.ordinal);
    [
        ordinal(session.compaction_tagged_entry(tag).await.unwrap()),
        ordinal(session.tagged_entry(tag).await.unwrap()),
    ]
}

/// The two rows a native run placed from `first` on each start above `given`, the highest
/// number before the run, in both numberings, and the first number of each finds it.
async fn numbers_rows(session: &Session<&MemoryBackend>, first: u64, given: u64) {
    let rows = session.entries(first, 10).await.unwrap();
    assert_eq!(rows.len(), 2);
    for (high, row) in (given..).zip(rows) {
        let facts = row.state.facts.unwrap();
        let runner = facts.runner_tag_base.unwrap();
        assert!(facts.tag_base >= high, "{} below {high}", facts.tag_base);
        assert!(runner >= high, "{runner} below {high}");
        let [compaction, _] = holder(session, facts.tag_base + 1).await;
        assert_eq!(compaction, Some(row.ordinal));
        let [_, own] = holder(session, runner + 1).await;
        assert_eq!(own, Some(row.ordinal));
    }
}

/// Whatever the archive's first message, whether its import is sealed or reopened, and whether
/// the run's plan names a compaction provider, a first run starts and numbers on from the highest
/// imported number. A later run can add the provider, though the window never held the messages
/// before the archive's first.
#[tokio::test]
async fn a_first_run_in_an_archive_starts_above_every_imported_number() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for (first, tag_before) in [(901, 5_000), (1, 0)] {
            for contract in [false, true] {
                for stage in ["open", "sealed", "reopened"] {
                    let case = format!("{first} {contract} {stage}");
                    let backend: &'static MemoryBackend = Box::leak(Default::default());
                    let mut session = archive(backend, cipher, first, tag_before).await;
                    let rows = [(2, tag_before, None), (3, tag_before + 10, None)];
                    import(&mut session, &rows, true).await;
                    let given = tag_before + 13;
                    if stage != "open" {
                        session.seal_import_end(1_000).await.unwrap();
                    }
                    if stage == "reopened" {
                        session = reopen(session, backend, cipher).await;
                    }
                    let mut parts = MemoryParts::default();
                    assert_eq!(
                        lifetime_tag_high(&session.conversation, &session.operations),
                        Ok(given),
                        "{case}"
                    );
                    assert_eq!(
                        shown_high(&session, &parts, false, &RunFacts::default())
                            .await
                            .unwrap(),
                        given,
                        "{case}"
                    );
                    try_run(&mut session, &mut parts, "native-1", contract)
                        .await
                        .unwrap_or_else(|error| panic!("{case}: {error:?}"));
                    numbers_rows(&session, first + 2, given).await;
                    // The imported numbers still name the imported rows.
                    for (tag, row) in [(1, 0), (2, 0), (11, 1), (13, 1)] {
                        let [compaction, _] = holder(&session, tag_before + tag).await;
                        assert_eq!(compaction, Some(first + row), "{case}, number {tag}");
                    }
                    // So does a second run, after a reopen, whose plan names a provider.
                    session = reopen(session, backend, cipher).await;
                    let given =
                        lifetime_tag_high(&session.conversation, &session.operations).unwrap();
                    try_run(&mut session, &mut parts, "native-2", true)
                        .await
                        .unwrap_or_else(|error| panic!("{case}: {error:?}"));
                    numbers_rows(&session, first + 4, given).await;
                }
            }
        }
    }
}

/// A row that lists 12 and 17 and has no base in the runner's numbering: the run continues
/// after 17 in both, and 12 and 17 stay the imported row's.
#[tokio::test]
async fn a_first_run_after_listed_numbers_repeats_none_of_them() {
    for first in [901, 1] {
        for contract in [false, true] {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, Cipher::None, first, 0).await;
            let listed = r#"{"part_numbers":[12,null,17]}"#;
            import_with(&mut session, &[(3, 10, None)], true, Some(listed)).await;
            try_run(
                &mut session,
                &mut MemoryParts::default(),
                "native",
                contract,
            )
            .await
            .unwrap();
            numbers_rows(&session, first + 1, 17).await;
            for tag in [12, 17] {
                assert_eq!(holder(&session, tag).await, [Some(first); 2]);
            }
            assert_eq!(holder(&session, 13).await, [None; 2]);
        }
    }
}

/// An imported run that shows no numbers counts no parts of its rows, but a row that names a
/// base of the runner's still has the numbers after it: 6 and 7 are its two texts.
#[tokio::test]
async fn a_first_run_starts_above_the_runners_numbers_of_an_imported_row() {
    for sealed in [false, true] {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, Cipher::None, 1, 0).await;
        import(&mut session, &[(2, 0, Some(5))], true).await;
        if sealed {
            session.seal_import_end(1_000).await.unwrap();
        }
        try_run(&mut session, &mut MemoryParts::default(), "native", false)
            .await
            .unwrap();
        numbers_rows(&session, 2, 7).await;
        for tag in [6, 7] {
            assert_eq!(holder(&session, tag).await[1], Some(1), "number {tag}");
        }
    }
}

/// A session that wasn't created as an archive becomes one when it seals an import's end. One
/// whose history an ordinary seal took still can't start a run without a compaction cut.
#[tokio::test]
async fn only_an_archive_starts_a_run_above_sealed_history_without_a_cut() {
    for import_end in [true, false] {
        let backend = MemoryBackend::default();
        let mut session =
            Session::create(&backend, addr(), triple(), &deployment(Cipher::None), false)
                .await
                .unwrap();
        import(&mut session, &[(2, 0, None)], false).await;
        let mut parts = MemoryParts::default();
        if import_end {
            session.seal_import_end(1_000).await.unwrap();
        } else {
            let cut = session.next_seq() + 1;
            import(&mut session, &[(2, 2, None)], false).await;
            session.seal(Some(cut), 1_000).await.unwrap();
        }
        assert_eq!(session.conversation.window_start(), 2);
        let started = try_run(&mut session, &mut parts, "native", false).await;
        if import_end {
            started.unwrap();
            numbers_rows(&session, 2, 2).await;
        } else {
            assert!(
                matches!(
                    started,
                    Err(LoopError::Unsupported(
                        "a new run after history was sealed without a compaction cut"
                    ))
                ),
                "{started:?}"
            );
        }
    }
}

/// While a cut's history isn't sealed yet, the window still holds every message, so the numbers
/// come from the messages, not from the cut's marker. Nothing of sealed history is kept for the
/// runs of such a session either. Both hold wherever the session's messages begin.
#[tokio::test]
async fn a_session_with_nothing_sealed_is_read_from_its_window_alone() {
    for (first, tag_before) in [(1, 0), (901, 5_000)] {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, Cipher::None, first, tag_before).await;
        let rows = [(2, tag_before, None), (3, tag_before + 10, None)];
        import(&mut session, &rows, true).await;
        let marker = Record::Marker(broca_session_store::record::Marker {
            view_version: 1,
            first_kept_mid: format!("source-{}", first + 1),
            first_kept_ordinal: first + 1,
            // Higher than any number, so that counting it shows.
            checkpoint: tag_before + 50,
            harness: None,
            session: None,
        });
        session.append(&[marker], true).await.unwrap();
        let parts = MemoryParts::default();
        assert_eq!(
            shown_high(&session, &parts, false, &RunFacts::default())
                .await
                .unwrap(),
            tag_before + 13,
            "from {first}"
        );

        let backend = MemoryBackend::default();
        let mut session = archive(&backend, Cipher::None, first, tag_before).await;
        try_run(&mut session, &mut MemoryParts::default(), "native", true)
            .await
            .unwrap();
        assert_eq!(session.conversation.window_start(), first);
        assert!(session.sealed_derived().is_none(), "from {first}");
    }
}
