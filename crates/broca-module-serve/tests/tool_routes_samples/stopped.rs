//! Which modules `session.stop_all` asks on other computers: those that a tool route of the plan in
//! force names, and those that a call of the run to stop went to.

use super::*;
use broca_module::stop_all::{ModuleStop, SessionStopper, StopTarget};

#[derive(Default)]
struct Asked(Mutex<Vec<StopTarget>>);

#[async_trait]
impl SessionStopper for Asked {
    async fn stop_session(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        target: &StopTarget,
        _: &str,
        _: tokio::time::Instant,
    ) -> ModuleStop {
        self.0.lock().unwrap().push(target.clone());
        ModuleStop::Unreachable
    }
}

async fn stop(rig: &mut Rig, asked: &Asked, params: Value) -> (Vec<StopTarget>, Value) {
    let reply = rig
        .request(7, json!({"method": "session.stop_all", "params": params}))
        .await;
    let asked = std::mem::take(&mut *asked.0.lock().unwrap());
    (asked, result(&reply))
}

#[tokio::test]
async fn modules_on_other_computers_are_asked_once_each() {
    broca_protocol::serve_tool_routes_for_test();
    let mut rig = Rig::start("routes-stop-all").await;
    let asked = Arc::new(Asked::default());
    rig.registry().set_session_stopper(asked.clone());
    *rig.script.tool_plane.lock().unwrap() = Some(Arc::new(FedFixture::default()));
    let v = vectors();
    let routed = plan(true);
    let here = StopTarget {
        provider: "aft".into(),
        peer: None,
        module: "aft".into(),
        session_identity: false,
    };
    let on = |peer: &str, module: &str| StopTarget {
        peer: Some(peer.into()),
        module: module.into(),
        ..here.clone()
    };
    let laptop = on("laptop", REMOTE);
    let desktop = on("desktop", "fed:abcdef0123456789abcdef0123456789:aft");

    rig.script.push(&[
        Step::Stream(vec![
            call("first", "read", v["model_arguments"].clone()),
            call("second", "read", v["model_arguments"].clone()),
        ]),
        Step::Text("done"),
    ]);
    let first = send(&mut rig, routed, false).await;
    rig.wait_idle().await;
    let (targets, reply) = stop(&mut rig, &asked, json!({"request_id": "routed"})).await;
    assert_eq!(targets, [here.clone(), laptop.clone(), desktop]);
    assert_eq!(
        reply["providers"],
        json!([
            {"provider": "aft", "outcome": "unreachable"},
            {"provider": "aft", "peer": "laptop", "outcome": "unreachable"},
            {"provider": "aft", "peer": "desktop", "outcome": "unreachable"},
        ])
    );

    // The next turn's plan has no routes. The first turn's call still says where it went.
    let refresh = json!({"plan": plan(false), "policy": "immediately", "generation": 1});
    let accepted = rig
        .request(7, json!({"method": "session.refresh", "params": refresh}))
        .await;
    result(&accepted);
    rig.script.push(&[Step::Text("done")]);
    let next = json!({"prompt": "go on", "send_id": "next", "model": {"provider": "fake", "model": "fake"}});
    let sent = rig
        .request(7, json!({"method": "session.send", "params": next}))
        .await;
    result(&sent);
    rig.wait_for_finished(2).await;
    rig.wait_idle().await;
    let (targets, _) = stop(&mut rig, &asked, json!({"request_id": "latest"})).await;
    assert_eq!(targets, std::slice::from_ref(&here));
    let named = json!({"request_id": "named", "run_id": first});
    let (targets, _) = stop(&mut rig, &asked, named).await;
    assert_eq!(targets, [here, laptop]);
    rig.finish().await;
}
