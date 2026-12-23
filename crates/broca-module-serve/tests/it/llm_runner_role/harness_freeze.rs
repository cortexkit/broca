use super::*;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::record::{HarnessFrozen, HarnessThawed};
use broca_session_store::session::Session;
use serde_json::json;

async fn seed(rig: &Rig, record: Record) {
    assert!(rig.registry().slot_state(&rig.session).is_none());
    let runtime = rig.registry().store_runtime().unwrap();
    let class = runtime.class_of(&rig.session).unwrap().unwrap();
    let mut session = Session::load(
        LocalBackend::for_state_root(class.store_root(&rig.dir), &rig.dir),
        SessionAddr(broca_core::session_addr(&rig.session)),
        &SessionTriple {
            project_root: rig.session.project_root.display().to_string(),
            harness: rig.session.harness.clone(),
            session: rig.session.session.clone(),
        },
        runtime.deployment(),
    )
    .await
    .unwrap();
    session.append(&[record], true).await.unwrap();
    session.close().await.unwrap();
}

async fn boot(rig: &Rig) {
    rig.registry().enable_restart_resumes();
    let sweep = rig.registry().recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
}

async fn run_records(rig: &Rig) -> Vec<Record> {
    let runtime = rig.registry().store_runtime().unwrap();
    let view = runtime.current_view(&rig.session).await.unwrap().unwrap();
    view.records_from(0)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| {
            matches!(
                record,
                Record::RunStart(_)
                    | Record::Pause(_)
                    | Record::Resumed(_)
                    | Record::StepStart(_)
                    | Record::BatchStart(_)
                    | Record::ToolIntent(_)
                    | Record::RunEnd(_)
            )
            .then_some(record)
        })
        .collect()
}

#[tokio::test]
async fn harness_freeze_boot_keeps_reads_live_and_thaw_continues_the_same_run() {
    for frozen in [false, true] {
        let mut rig = Rig::start(&format!("harness-freeze-bootstrap-{frozen}")).await;
        rig.script.push(&[Step::Call("before-freeze")]);
        rig.script.hold_tool(true);
        let send = rig
            .send_with(
                "before-freeze",
                "before freeze",
                None,
                json!({"on_restart":"resume"}),
            )
            .await;
        let run = result(&send)["run_id"].as_str().unwrap().to_owned();
        rig.wait_entered().await;
        rig = rig.restart_at_tool_boundary().await;
        if frozen {
            seed(
                &rig,
                Record::HarnessFrozen(HarnessFrozen {
                    move_id: "move-one".into(),
                    request_key: "freeze-one".into(),
                }),
            )
            .await;
            let before = run_records(&rig).await;
            boot(&rig).await;
            let status = call(&mut rig, "run.status", json!({"run_id":run})).await;
            assert_eq!(result(&status)["state"], "paused");
            let transcript = call(&mut rig, "session.read", json!({})).await;
            assert!(result(&transcript).to_string().contains("before freeze"));
            assert!(rig.script.rendered.lock().unwrap().is_empty());
            assert_eq!(run_records(&rig).await, before);
            assert!(rig.registry().stop_and_seal().await);
            rig = rig.restart().await;
            seed(
                &rig,
                Record::HarnessThawed(HarnessThawed {
                    move_id: "move-one".into(),
                    request_key: "abort-one".into(),
                }),
            )
            .await;
        }
        rig.script.push(&[Step::Text("continued after boot")]);
        boot(&rig).await;
        broca_test_support::wait_until("boot run completes", || async {
            let state = rig
                .registry()
                .run_status(&rig.session, RunId(run.clone()))
                .await;
            let status = serde_json::to_value(state.unwrap()).unwrap();
            if status["state"] == "completed" {
                Ok(())
            } else {
                Err(status.to_string())
            }
        })
        .await;
        rig.wait_idle().await;
        assert_eq!(rig.script.rendered.lock().unwrap().len(), 1);
        let answer = call(&mut rig, "run.result", json!({"run_id":run})).await;
        assert_eq!(
            result(&answer)["final_message"]["text"],
            "continued after boot"
        );
        rig.finish().await;
    }
}
