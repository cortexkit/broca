//! Compare closed plan reads with the same requests built from a full stored view.

use super::head::{both_in, core, occipital, send_titled};
use super::{head_scope, module, Module};
use crate::actor::{SendOutcome, SendPlan, SessionRefreshOutcome};
use crate::serve::{ServeError, ServeHandler, SessionImportRequest};
use crate::store_open::{triple, StoreRuntime};
use crate::store_plan_view::Error;
use broca_protocol::{BindPrincipal, ModelHandle, RunId, SendScope};
use broca_records::{record::PlanManifest, session_storage::StorageClass};
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    keys::Cipher,
    record::Record,
    session::{Session, SessionView},
};
use broca_wire::{plan_view::PlanViewResponse, BaselineReply};
use std::sync::Arc;

mod authorization;
mod open_setup;

const CLASS: StorageClass = StorageClass::Ordinary;

fn runtime(m: &Module) -> Arc<StoreRuntime> {
    m.registry.store_runtime().unwrap()
}

fn addr(m: &Module) -> SessionAddr {
    SessionAddr(broca_core::session_addr(&m.key))
}

async fn full_view(m: &Module) -> SessionView<LocalBackend> {
    let runtime = runtime(m);
    Session::view(
        runtime.backend(CLASS),
        addr(m),
        &triple(&m.key),
        runtime.deployment(),
    )
    .await
    .unwrap()
}

async fn plan_from_view(
    m: &Module,
    view: &Session<LocalBackend>,
) -> Result<PlanViewResponse, Error> {
    let runtime = runtime(m);
    crate::store_plan_view::build(view, runtime.parts_for(CLASS, view.head().cipher())).await
}

fn baseline_from_view(m: &Module, view: &Session<LocalBackend>) -> BaselineReply {
    let runtime = runtime(m);
    let Some(facts) =
        crate::store_plan_change::baseline(view, runtime.parts_for(CLASS, view.head().cipher()))
            .unwrap()
    else {
        return BaselineReply::not_yet();
    };
    let mut baseline = facts.baseline;
    baseline.cache = facts
        .first_config
        .as_ref()
        .and_then(|config| m.registry.cache_declaration(config))
        .map(|d| d.to_wire());
    BaselineReply::ready(baseline)
}

fn plan_bytes(reply: Result<PlanViewResponse, Error>) -> Result<Vec<u8>, &'static str> {
    match reply {
        Ok(reply) => Ok(serde_json::to_vec(&reply).unwrap()),
        Err(Error::NoPlan) => Err("no_plan"),
        Err(Error::TooLarge) => Err("too_large"),
        Err(other) => panic!("plan read failed: {other:?}"),
    }
}

async fn plan(m: &Module) -> Result<PlanViewResponse, Error> {
    crate::store_plan_view::serve(&m.registry, &runtime(m), &m.key).await
}

async fn baseline(
    m: &Module,
    principal: Option<&BindPrincipal>,
) -> Result<BaselineReply, ServeError> {
    m.registry
        .baseline(&m.key, principal, &SendScope::Internal)
        .await
}

fn view_counts(
    m: &Module,
) -> (
    u64,
    u64,
    std::collections::BTreeMap<String, broca_wire::ViewLoads>,
) {
    let counts = runtime(m).views().memory(|_| 0);
    (
        counts.loads.unwrap(),
        counts.hits.unwrap(),
        counts.loads_by_reason.unwrap(),
    )
}

async fn compare(m: &Module, owner: Option<&BindPrincipal>, already_kept: bool) {
    let view = full_view(m).await;
    let expected_plan = plan_bytes(plan_from_view(m, &view).await);
    let expected_baseline = serde_json::to_vec(&baseline_from_view(m, &view)).unwrap();
    drop(view);

    let before = view_counts(m);
    assert_eq!(plan_bytes(plan(m).await), expected_plan);
    assert_eq!(
        serde_json::to_vec(&baseline(m, owner).await.unwrap()).unwrap(),
        expected_baseline
    );
    let after = view_counts(m);
    if already_kept {
        assert_eq!(
            after, before,
            "a projection hit must not load or access a stored view"
        );
    }
    assert_eq!(plan_bytes(plan(m).await), expected_plan);
    assert_eq!(
        serde_json::to_vec(&baseline(m, owner).await.unwrap()).unwrap(),
        expected_baseline
    );
    assert_eq!(
        view_counts(m),
        after,
        "the repeat must not access the full view cache"
    );
}

async fn send(m: &Module, run: &str, model: &str, first: Option<PlanManifest>, scoped: bool) {
    let mut request = super::super::tests::request("hello");
    request.model = ModelHandle::new("stub", model);
    request.principal = Some(core());
    if scoped {
        request.scope = head_scope(core());
    }
    request.tools = None;
    let plan = first.map(|manifest| SendPlan {
        identity: manifest.plan_identity.clone(),
        manifest: Some(Arc::new(manifest)),
        model_check: None,
    });
    assert!(matches!(
        send_titled(m, run, request, None, plan).await,
        SendOutcome::Active { .. }
    ));
    m.closed().await;
}

async fn refresh(m: &Module, generation: u64, manifest: PlanManifest) {
    let outcome = m
        .registry
        .route_session_refresh(
            &m.key,
            generation,
            "on_prefix_rebuild".into(),
            Box::new(manifest),
            Vec::new(),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(outcome, SessionRefreshOutcome::Accepted { .. }));
    m.closed().await;
}

struct FrozenModelCache;

impl crate::cache::CacheDeclarer for FrozenModelCache {
    fn declare(
        &self,
        config: &broca_records::record::RunConfig,
    ) -> Option<crate::cache::CacheDeclaration> {
        Some(crate::cache::CacheDeclaration {
            ttl_ms: Some(300_000),
            ttl_options_ms: vec![300_000],
            read_refreshes_ttl: Some(true),
            warm: Ok(()),
            basis: Some(config.model.model_id.clone()),
            requested_ttl_ms: None,
        })
    }
}

#[tokio::test]
async fn closed_plan_reads_match_full_views_after_pending_and_applied_refreshes() {
    use super::super::plan_view_tests::{attempted_step, manifest};
    use super::super::tests::text_step;

    for (cipher, scoped) in [(Cipher::XChaCha20Poly1305, true), (Cipher::None, false)] {
        let m = both_in(
            vec![
                attempted_step("first", Some("dated reply"), 500),
                text_step("next", "undated reply under the new prefix"),
            ],
            cipher,
        )
        .await;
        let first = manifest("first", true);
        let next = manifest("new prefix", false);
        send(&m, "r1", "claude-sonnet-4-5", Some(first), scoped).await;
        // The prompt-cache declaration is applied after lookup, not frozen when the actor closes.
        m.registry.set_cache_declarer(Arc::new(FrozenModelCache));
        compare(&m, Some(&core()), true).await;
        let reply = plan(&m).await.unwrap();
        assert_eq!(reply.system.items.as_ref().unwrap().len(), 2);
        assert!(reply.tools.iter().all(|tool| tool.tokens.is_some()));
        assert!(reply.newest_step.unwrap().reply_mid.is_some());

        refresh(&m, 1, next).await;
        // A refresh-only reopen may not have the dated step's records in memory at close.
        compare(&m, Some(&core()), false).await;
        let pending = plan(&m).await.unwrap();
        assert_eq!(pending.generation, 0);
        assert_eq!(pending.pending.unwrap().generation, 1);

        send(&m, "r2", "claude-sonnet-4-6", None, scoped).await;
        compare(&m, Some(&core()), false).await;
        let applied = plan(&m).await.unwrap();
        assert_eq!(applied.generation, 1);
        assert!(
            applied.newest_step.is_none(),
            "the older dated attempt was under another plan"
        );
        assert!(applied.pending.is_none());
        let owner = baseline(&m, Some(&core())).await.unwrap();
        let wire = serde_json::to_value(owner).unwrap();
        assert_eq!(wire["baseline"]["cache"]["basis"], "claude-sonnet-4-5");
        let counts = view_counts(&m);
        let Err(ServeError::ScopeRefused(broca_core::ScopeRefusal::OwnerMismatch(mismatch))) =
            baseline(&m, Some(&occipital())).await
        else {
            panic!("a projection must still enforce the first run's owner");
        };
        assert_eq!(
            matches!(*mismatch, broca_core::OwnerMismatch::Scoped { .. }),
            scoped
        );
        assert_eq!(counts, view_counts(&m));
    }
}

#[tokio::test]
async fn closed_plan_reads_match_full_views_after_import() {
    use broca_protocol::{ContentBlock, Message, Role};

    let m = module(Vec::new()).await;
    m.registry
        .import(SessionImportRequest {
            project_id: None,
            principal: None,
            scope: SendScope::Internal,
            session: m.key.clone(),
            run_id: RunId("import".into()),
            messages: vec![Message::new(
                Role::User,
                vec![ContentBlock::Text {
                    text: "imported".into(),
                }],
            )],
            source_ref: "fixture:transcript".into(),
        })
        .await
        .unwrap();
    m.closed().await;
    compare(&m, None, false).await;
    assert!(matches!(plan(&m).await, Err(Error::NoPlan)));
}

#[tokio::test]
async fn closed_plan_reads_keep_absent_dates_and_the_frame_refusal() {
    use super::super::{plan_view_tests::manifest, tests::text_step};
    use broca_session_store::record::PartKind;

    let mut m = module(vec![text_step("a", "fixture reply")]).await;
    let mut manifest = manifest("unknown join", false);
    manifest.join_version = 99;
    send(
        &m,
        "initial",
        "claude-sonnet-4-5",
        Some(manifest.clone()),
        false,
    )
    .await;
    let view = full_view(&m).await;
    let mut start = view.operations.owner.first_start.clone().unwrap();
    let mut end = view
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, r)| match r {
            Record::RunEnd(end) => Some(end),
            _ => None,
        })
        .unwrap();
    drop(view);

    m.key.session = "frame-check".into();
    start.ts_ms = None;
    end.ts_ms = None;
    let store = runtime(&m);
    let mut writer = Session::create(
        store.backend(CLASS),
        addr(&m),
        triple(&m.key),
        store.deployment(),
        true,
    )
    .await
    .unwrap();
    writer
        .append(
            &[
                Record::RunStart(Box::new(start.clone())),
                Record::RunEnd(end.clone()),
            ],
            true,
        )
        .await
        .unwrap();
    drop(writer);
    compare(&m, Some(&core()), false).await;
    let reply = plan(&m).await.unwrap();
    assert!(reply.applied_at_ms.is_none() && reply.newest_step.is_none());
    assert!(
        reply.system.items.is_none(),
        "an unknown join does not supply ranges"
    );

    let mut writer = m.load().await;
    let mut parts = store.parts_for(CLASS, writer.head().cipher()).clone();
    manifest.system_text = "x".repeat(broca_wire::SUBC_MAX_FRAME_BYTES as usize);
    start.setup.retain(|part| {
        !matches!(
            part.kind,
            PartKind::Plan
                | PartKind::Tools
                | PartKind::ProviderAnswer
                | PartKind::SystemText
                | PartKind::Declarations
        )
    });
    start.run_choices.as_mut().unwrap()["manifest"] =
        broca_session_loop::run::manifest_parts(&manifest, &mut parts, &mut start.setup)
            .unwrap()
            .unwrap();
    start.run_id = "too-large".into();
    start.send_id = Some("too-large".into());
    end.run_id = start.run_id.clone();
    writer
        .append(
            &[Record::RunStart(Box::new(start)), Record::RunEnd(end)],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    compare(&m, Some(&core()), false).await;
    assert!(matches!(plan(&m).await, Err(Error::TooLarge)));
}

#[tokio::test]
async fn closed_plan_reads_drop_an_undone_mid_and_keep_a_legacy_reply_mid() {
    use super::super::plan_view_tests::{attempted_step, manifest};

    let m = module(vec![attempted_step("first", Some("discarded reply"), 500)]).await;
    send(
        &m,
        "r1",
        "claude-sonnet-4-5",
        Some(manifest("first", false)),
        false,
    )
    .await;
    compare(&m, Some(&core()), true).await;
    let removed = plan(&m)
        .await
        .unwrap()
        .newest_step
        .unwrap()
        .reply_mid
        .unwrap();
    let mut writer = m.load().await;
    let records = writer.open_log_records().await.unwrap();
    let renamed = |record: &Record, run: &str| {
        let mut record = record.clone();
        match &mut record {
            Record::RunStart(s) => {
                s.run_id = run.into();
                s.send_id = Some(run.into());
            }
            Record::Input(input) => input.run_id = run.into(),
            Record::StepStart(s) => {
                s.run_id = run.into();
                s.mid = None;
            }
            Record::Attempt(a) => {
                a.run_id = run.into();
                a.sent_at_ms = Some(900);
            }
            Record::Assistant(a) => a.run_id = run.into(),
            Record::StepEnd(e) => e.run_id = run.into(),
            Record::RunEnd(e) => e.run_id = run.into(),
            Record::EntryFacts(f) => {
                let f = Arc::make_mut(f);
                f.run_id = Some(run.into());
                if f.ordinal == 2 {
                    f.mid = "legacy-reply-2".into();
                }
            }
            _ => panic!("unexpected record in resend fixture"),
        }
        record
    };
    let record =
        |matches: fn(&Record) -> bool| &records.iter().find(|(_, r)| matches(r)).unwrap().1;
    let input_facts = record(|r| matches!(r, Record::EntryFacts(f) if f.ordinal == 1));
    let Record::EntryFacts(facts) = input_facts else {
        unreachable!()
    };
    let input_mid = facts.mid.clone();
    let tag_high = writer.operations.on_contract().then(|| {
        broca_session_store::placement::lifetime_tag_high(&writer.conversation, &writer.operations)
            .unwrap()
    });
    writer
        .revert(
            &input_mid,
            vec![
                renamed(record(|r| matches!(r, Record::RunStart(_))), "resend"),
                renamed(record(|r| matches!(r, Record::Input(_))), "resend"),
                renamed(input_facts, "resend"),
            ],
            tag_high,
            700,
        )
        .await
        .unwrap();
    assert!(writer.entry_by_mid(&removed).await.unwrap().is_none());
    let end = record(|r| matches!(r, Record::RunEnd(_)));
    writer
        .append(&[renamed(end, "resend")], true)
        .await
        .unwrap();
    writer.close().await.unwrap();

    let before = view_counts(&m);
    compare(&m, Some(&core()), false).await;
    let after = view_counts(&m);
    assert_eq!(
        after.0,
        before.0 + 1,
        "the undo changes the cached position"
    );
    assert_eq!(after.2["session.plan_view"].loads, 1);
    let step = plan(&m).await.unwrap().newest_step.unwrap();
    assert_eq!(
        step.at_ms, 500,
        "the abandoned run's attempt is still in the ledger"
    );
    assert!(
        step.reply_mid.is_none(),
        "the abandoned reply is not in the live transcript"
    );

    let mut writer = m.load().await;
    let legacy = [
        record(|r| matches!(r, Record::RunStart(_))),
        record(|r| matches!(r, Record::StepStart(_))),
        record(|r| matches!(r, Record::Attempt(_))),
        record(|r| matches!(r, Record::Assistant(_))),
        record(|r| matches!(r, Record::StepEnd(_))),
        record(|r| matches!(r, Record::EntryFacts(f) if f.ordinal == 2)),
        end,
    ]
    .map(|r| renamed(r, "legacy"));
    writer.append(&legacy, true).await.unwrap();
    writer.close().await.unwrap();
    compare(&m, Some(&core()), false).await;
    let step = plan(&m).await.unwrap().newest_step.unwrap();
    assert_eq!(step.at_ms, 900);
    assert_eq!(step.reply_mid.as_deref(), Some("legacy-reply-2"));
}

#[tokio::test]
async fn closed_plan_reads_recover_an_unfinished_cut_before_replying() {
    use super::super::plan_view_tests::{attempted_step, manifest};

    let m = module(vec![attempted_step("a", Some("fixture reply"), 500)]).await;
    send(
        &m,
        "initial",
        "claude-sonnet-4-5",
        Some(manifest("first", false)),
        false,
    )
    .await;
    compare(&m, Some(&core()), true).await;
    let mut writer = m.load().await;
    let mut start = writer.operations.owner.first_start.clone().unwrap();
    start.run_id = "orphan".into();
    start.send_id = Some("orphan".into());
    writer
        .append(
            &[
                Record::RunStart(Box::new(start)),
                Record::StepStart(broca_session_store::record::StepStart {
                    run_id: "orphan".into(),
                    answer_check: None,
                    step_id: 1,
                    mid: None,
                    started_at_ms: None,
                    account_ref: None,
                    steers: Vec::new(),
                }),
            ],
            true,
        )
        .await
        .unwrap();
    drop(writer);
    let observed = full_view(&m).await;
    assert!(crate::store_actor::recovery_changes_reads(
        &observed.operations
    ));
    drop(observed);

    baseline(&m, Some(&core())).await.unwrap();
    // Opening a session interrupted at StepStart records its resume and pause before answering.
    let observed = full_view(&m).await;
    assert!(observed
        .open_log_records()
        .await
        .unwrap()
        .iter()
        .any(|(_, r)| matches!(r, Record::Pause(pause) if pause.run_id == "orphan" && pause.reason == broca_protocol::PauseReason::Restart)));
    m.closed().await;
}

#[test]
#[ignore = "synthetic 40k-message allocation measurement"]
fn closed_plan_reads_40k_peak() {
    use super::super::plan_view_tests::manifest;
    use super::super::tests::text_step;
    use broca_session_store::synthetic::{self, Shape};
    use broca_test_support::alloc::Group;

    let group = Group::new();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .on_thread_start(group.joiner())
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let m = both_in(vec![text_step("a", "admitting reply")], Cipher::None).await;
        send(&m, "initial", "claude-sonnet-4-5", Some(manifest("measurement", false)), false).await;
        let mut writer = m.load().await;
        let records = writer.open_log_records().await.unwrap();
        let mut start = records.iter().find(|(_, r)| matches!(r, Record::RunStart(_))).unwrap().1.clone();
        let mut end = records.iter().find(|(_, r)| matches!(r, Record::RunEnd(_))).unwrap().1.clone();
        if let (Record::RunStart(start), Record::RunEnd(end)) = (&mut start, &mut end) {
            start.run_id = "final".into();
            start.send_id = Some("final".into());
            end.run_id = "final".into();
        } else {
            unreachable!();
        }
        drop(records);
        let written = synthetic::write(&mut writer, &Shape::production(40_000)).await.unwrap();
        assert!(written.messages >= 40_000);
        // After the synthetic plan-less runs, freeze the initial manifest as the applied plan.
        // Its newest dated attempt still comes from the synthetic ledger.
        writer.append(&[start, end], true).await.unwrap();
        writer.close().await.unwrap();

        let measure = group.start();
        let view = full_view(&m).await;
        let old_plan = plan_bytes(plan_from_view(&m, &view).await).unwrap();
        let plan_cold = measure.read().peak;
        drop(measure);
        drop(view);

        let measure = group.start();
        let view = full_view(&m).await;
        let old_baseline = serde_json::to_vec(&baseline_from_view(&m, &view)).unwrap();
        let baseline_cold = measure.read().peak;
        drop(measure);
        drop(view);

        // The large append advanced past the closing actor's projection. A cold miss learns
        // both answers from one full view at the new position.
        assert_eq!(plan_bytes(plan(&m).await).unwrap(), old_plan);
        let before = view_counts(&m);
        let measure = group.start();
        let new_plan = plan_bytes(plan(&m).await).unwrap();
        let plan_hit = measure.read().peak;
        drop(measure);
        assert_eq!(new_plan, old_plan);

        let measure = group.start();
        let new_baseline = serde_json::to_vec(&baseline(&m, Some(&core())).await.unwrap()).unwrap();
        let baseline_hit = measure.read().peak;
        drop(measure);
        assert_eq!(new_baseline, old_baseline);
        assert_eq!(view_counts(&m), before);

        println!("{} messages, {} synthetic records; peak requested bytes: session.plan_view {plan_cold} cold -> {plan_hit} hit, session.baseline {baseline_cold} cold -> {baseline_hit} hit", written.messages, written.records);
        assert!(plan_hit < plan_cold / 10 && baseline_hit < baseline_cold / 10);
    });
}
