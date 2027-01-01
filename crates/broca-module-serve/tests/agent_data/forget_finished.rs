use super::*;
use broca_module::cut_state::Reply;
use contract::{step::Step, Op};
use std::{
    fs,
    time::{Duration, UNIX_EPOCH},
};

const NOW: u64 = 1_800_000_000_000;
const OLD: u64 = NOW - 31 * 86_400_000;

async fn start_retention(rig: &Rig) {
    let service = Arc::new(
        broca_module::retention::RetentionService::new(
            &rig.root,
            Arc::new(broca_core::FileLeaseStore::new(rig.root.join("leases"))),
        )
        .unwrap(),
    );
    fs::write(
        rig.root.join("test-clock"),
        format!(r#"{{"now_ms":{NOW}}}"#),
    )
    .unwrap();
    service.clock.refresh().unwrap();
    rig.registry.set_retention_service(service);
    rig.registry.complete_part_names().await;
}

fn make_old(path: &Path) {
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(UNIX_EPOCH + Duration::from_millis(OLD))
        .unwrap();
}

async fn sweep(rig: &Rig, path: &Path) {
    rig.registry.sweep_once(NOW).await.unwrap();
    broca_test_support::wait_until("the finished cut has been forgotten", || async {
        if path.exists() {
            Err("cut record is still present".to_owned())
        } else {
            Ok(())
        }
    })
    .await;
}

#[tokio::test]
async fn a_forgotten_cut_answers_late_calls_like_an_unknown_cut_without_restoring_data() {
    for (name, op, previous) in [
        ("status", Op::Status, Step::Released),
        ("prepare", Op::Prepare, Step::Released),
        ("export", Op::Export, Step::Released),
        ("activate", Op::Activate, Step::Activated),
        ("release", Op::Release, Step::Released),
        ("abort", Op::Abort, Step::Aborted),
    ] {
        let rig = Rig::new(
            &format!("forget-late-{name}"),
            Arc::new(FakeDoor::default()),
        )
        .await;
        let key = rig.session("synthetic retired chat");
        let status_params = rig.params(CUT, std::slice::from_ref(&key));
        let mut params = status_params.clone();
        if op == Op::Release {
            params["holder"] = json!("synthetic receiver");
        }
        let cut = CutStore::new(&rig.root).path(CUT);
        let old_reply = (op != Op::Status).then(|| {
            vectors("replies.json")["replies"]
                .as_array()
                .unwrap()
                .iter()
                .find(|case| case["method"] == op.method())
                .unwrap()["reply"]
                .clone()
        });
        let recorded = CutState {
            step: previous,
            refs: Some(serde_json::from_value(params["refs"].clone()).unwrap()),
            sessions: [(
                params["refs"][0]["ref"].as_str().unwrap().to_owned(),
                key.clone(),
            )]
            .into(),
            replies: old_reply
                .iter()
                .map(|value| {
                    (
                        op.method().to_owned(),
                        Reply {
                            request: params.clone(),
                            value: value.clone(),
                        },
                    )
                })
                .collect(),
            ..CutState::default()
        };
        let mut wire = Wire::new(&rig, entorhinal(), true).await;
        broca_records::move_fence::atomic_json(&rig.root, &cut, &recorded).unwrap();
        assert_eq!(
            wire.call("status", status_params.clone()).await.unwrap()["step"],
            json!(previous)
        );
        if let Some(reply) = old_reply {
            assert_eq!(wire.call(name, params.clone()).await.unwrap(), reply);
        }
        start_retention(&rig).await;
        make_old(&cut);
        sweep(&rig, &cut).await;

        let mut never = params.clone();
        never["cutId"] = json!(BACK);
        let late = wire.call(name, params.clone()).await;
        assert_eq!(late, wire.call(name, never).await, "late {name}");
        match op {
            Op::Status => assert_eq!(late.unwrap(), json!({"step": Step::None})),
            Op::Prepare => {
                assert_code(late, "unknown_ref");
                // Admission is fresh, so a valid prepare can choose a new set of refs.
                wire.call("prepare", json!({"cutId": CUT, "refs": []}))
                    .await
                    .unwrap();
                assert_eq!(
                    wire.call("status", status_params).await.unwrap()["step"],
                    json!(Step::Prepared)
                );
            }
            _ => {
                let expected = contract::step::advance(op, Step::None);
                if let Some(case) = vectors("steps.json")["transitions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|case| case["from"] == json!(Step::None) && case["op"] == name)
                {
                    let refusal = expected.as_ref().err().map(|error| error.code());
                    assert_eq!(
                        refusal.as_ref().map(|code| code.as_str()),
                        case["refused"].as_str()
                    );
                }
                match expected {
                    Err(error) => {
                        assert_code(late, error.code().as_str());
                    }
                    Ok(step) => {
                        late.unwrap();
                        assert_eq!(
                            wire.call("status", status_params).await.unwrap()["step"],
                            json!(step)
                        );
                    }
                }
            }
        }
        assert!(rig.stored(&key).is_empty());
        assert!(!rig.staged(CUT, &key).exists());
        assert!(!rig.fence(&key).with_extension("moving").exists());
        assert!(!rig.fence(&key).with_extension("moved").exists());
        let reference = &recorded.refs.as_ref().unwrap().iter().next().unwrap().r#ref;
        let door = rig.door.streams.lock().unwrap();
        assert!(
            !door.contains_key(reference),
            "late {name} published a stream"
        );
    }
}

#[tokio::test]
async fn cut_forgetting_leaves_a_move_running_while_the_pass_removes_another_cut() {
    let rig = Rig::new("forget-overlap", Arc::new(FakeDoor::default())).await;
    let key = rig.session("synthetic moving chat");
    rig.seed(&key, true).await;
    start_retention(&rig).await;
    let store = CutStore::new(&rig.root);
    let active = store.path(CUT);
    let old = store.path(BACK);
    broca_records::move_fence::atomic_json(&rig.root, &active, &CutState::default()).unwrap();
    broca_records::move_fence::atomic_json(
        &rig.root,
        &old,
        &CutState {
            step: Step::Aborted,
            ..CutState::default()
        },
    )
    .unwrap();
    make_old(&active);
    make_old(&old);
    let before = fs::read(&active).unwrap();

    let (came, entered) = tokio::sync::oneshot::channel();
    let (go_on, resume) = tokio::sync::oneshot::channel();
    *rig.door.pause.lock().unwrap() = Some(Pause {
        came,
        go_on: resume,
    });
    let mut wire = Wire::new(&rig, entorhinal(), true).await;
    let params = rig.params(CUT, std::slice::from_ref(&key));
    let preparing = tokio::spawn(async move { wire.call("prepare", params).await });
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, entered)
        .await
        .unwrap()
        .unwrap();
    sweep(&rig, &old).await;
    assert_eq!(fs::read(&active).unwrap(), before);
    go_on.send(()).unwrap();
    preparing.await.unwrap().unwrap();
    let state: CutState = broca_records::move_fence::read_json(&active)
        .unwrap()
        .unwrap();
    assert_eq!(state.step, Step::Prepared);
    assert!(state.intent.is_none());
}
