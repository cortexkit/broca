use super::*;
use crate::store_actor::StoreActor;
use broca_records::session_storage::StorageClass;
use broca_session_loop::{parts::Parts, writer::RidingCandidate};
use broca_session_store::{
    backend::MemoryBackend,
    keys::DeploymentKey,
    record::{SessionRefresh, StepStart, ViewApplied},
    session::Session,
};

fn refresh(generation: u64, next: &PlanManifest, parts: &mut dyn Parts) -> Record {
    let mut setup = Vec::new();
    let manifest = broca_session_loop::run::manifest_parts(next, parts, &mut setup).unwrap();
    Record::SessionRefresh(SessionRefresh {
        generation,
        policy: broca_protocol::session_change::ON_NEXT_VIEW.into(),
        run_in_progress: true,
        applies_from_next_run: false,
        setup,
        manifest,
        selection: None,
        refetch: Vec::new(),
        system_note: None,
        accepted_at_ms: Some(generation),
        model_timing: None,
    })
}

fn ride_boundary(step: u64, view: u64) -> [Record; 2] {
    [
        Record::StepStart(StepStart {
            run_id: "r2".into(),
            answer_check: None,
            step_id: step,
            mid: None,
            started_at_ms: None,
            account_ref: None,
            steers: Vec::new(),
        }),
        Record::ViewApplied(ViewApplied {
            step_id: step,
            version: view,
            checksum: format!("view-{view}"),
            head_kept: Some(true),
        }),
    ]
}

async fn ride(actor: &mut StoreActor<MemoryBackend>, step: u64, view_version: u64) {
    let candidate = RidingCandidate {
        run_id: "r2".into(),
        step,
        model: broca_protocol::ModelHandle::new("anthropic", "claude-opus-5-5"),
        view_version,
        shape: None,
    };
    let refresh = actor
        .riding_refresh(candidate, None, &mut Default::default())
        .await
        .expect("the newer applied view is a riding point");
    assert_eq!(refresh.applied.at_step, Some(step));
    actor
        .session
        .append(&[Record::RefreshApplied(refresh.applied)], true)
        .await
        .unwrap();
}

#[tokio::test]
async fn program_removal_mid_run_keeps_the_written_origin_across_absence_and_restart() {
    let first = program_surface(
        "plan-1",
        &["read"],
        json!({"direct":["read"],"tools":["read"]}),
    );
    let moved = moved_surface();
    let (module, executor) = module_with_executor(
        writer::claude(vec![
            writer::confirmed(text_step("seed", "ready")),
            writer::confirmed(text_step("started", "one step")),
        ]),
        true,
        false,
    )
    .await;
    writer::send_claude(&module, "r1", Some(&first)).await;
    assert_accepts(note_refresh(&module, 1, &moved, None).await, false);
    flush(&module).await;
    writer::send_claude(&module, "r2", None).await;

    let source = module.load().await;
    let address = source.address().clone();
    let triple = source.head().triple.clone();
    let key = DeploymentKey::new(1, &[7; 32]);
    let runtime = module.registry.store_runtime().unwrap();
    let mut parts = runtime
        .parts_for(StorageClass::Ordinary, source.head().cipher())
        .clone();
    let origin = ToolRemoval {
        name: "read".into(),
        provider: Some("fixture".into()),
        preset: Some("s".into()),
        moved: true,
    };
    let prefix = records(&module)
        .await
        .into_iter()
        .take_while(|record| !matches!(record, Record::RunEnd(end) if end.run_id == "r2"))
        .collect::<Vec<_>>();
    let apply = prefix
        .iter()
        .find_map(|record| match record {
            Record::RefreshApplied(apply) if apply.generation == 1 => Some(apply),
            _ => None,
        })
        .unwrap();
    assert_eq!(apply.at_step, None);
    assert_eq!(apply.removals.as_slice(), std::slice::from_ref(&origin));
    let mut next_step_end = prefix
        .iter()
        .find_map(|record| match record {
            Record::StepEnd(step) if step.run_id == "r2" => Some(step.clone()),
            _ => None,
        })
        .unwrap();
    next_step_end.step_id = 2;

    let mut session = Session::create(
        MemoryBackend::default(),
        address.clone(),
        triple.clone(),
        &key,
        true,
    )
    .await
    .unwrap();
    session.append(&prefix, true).await.unwrap();
    let mut absent = program_surface("absent", &[], json!({}));
    absent.fetches.clear();
    session
        .append(&[refresh(2, &absent, &mut parts)], true)
        .await
        .unwrap();
    session.append(&ride_boundary(2, 1), true).await.unwrap();
    let mut actor = StoreActor::new(
        module.key.clone(),
        session,
        executor.clone(),
        Box::new(parts.clone()),
    );
    ride(&mut actor, 2, 1).await;
    let removed_code = ToolRemoval {
        name: "codemode".into(),
        moved: false,
        ..origin.clone()
    };
    assert_eq!(
        actor.session.operations.run.as_ref().unwrap().removals,
        [
            removed_code.clone(),
            ToolRemoval {
                moved: false,
                ..origin.clone()
            }
        ]
    );
    actor
        .session
        .append(&[Record::StepEnd(next_step_end)], true)
        .await
        .unwrap();
    let backend = actor.session.backend().snapshot();

    for (provider, reoffered) in [("fixture", false), ("other", false), ("fixture", true)] {
        let mut restarted = Session::load(backend.snapshot(), address.clone(), &triple, &key)
            .await
            .unwrap();
        let mut returning = if reoffered {
            first.clone()
        } else {
            moved.clone()
        };
        let direct = if reoffered { "read" } else { "codemode" };
        set_program_selection(
            &mut returning,
            provider,
            json!({"tools":["read", "codemode"], "direct":[direct]}),
        );
        restarted
            .append(&[refresh(3, &returning, &mut parts)], true)
            .await
            .unwrap();
        restarted.append(&ride_boundary(3, 2), true).await.unwrap();
        let mut actor = StoreActor::new(
            module.key.clone(),
            restarted,
            executor.clone(),
            Box::new(parts.clone()),
        );
        ride(&mut actor, 3, 2).await;
        let run = actor.session.operations.run.as_ref().unwrap();
        let expected = if reoffered {
            vec![removed_code.clone()]
        } else {
            vec![ToolRemoval {
                moved: provider == "fixture",
                ..origin.clone()
            }]
        };
        assert_eq!(run.removals, expected);
    }
}
