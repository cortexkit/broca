//! Real ck-subc with an in-process SDK provider; vectors pin the role wire surface.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use broca_core::{compaction_provider::setup::SetupRequest, CompactionPlane};
use broca_protocol::BindIdentity;
use broca_subc::SubcCompactionPlane;
use serde_json::{json, Value};
use tokio::time::Instant;

use super::common::Rig;

fn fixture(name: &str) -> Value {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/compaction-provider-v1");
    serde_json::from_slice(&std::fs::read(root.join(name)).unwrap()).unwrap()
}
fn describe() -> Value {
    fixture("role-describe.json")["canonical"][0]["answer"].clone()
}

enum Reply {
    Json(Value),
    Refuse(&'static str),
    Silent,
    /// Answers with the value the test sends.
    Held(tokio::sync::oneshot::Receiver<Value>),
}
struct Script {
    describe: Value,
    replies: Mutex<VecDeque<Reply>>,
    binds: Mutex<Vec<Value>>,
    bodies: Mutex<Vec<Vec<u8>>>,
    seen: tokio::sync::Notify,
    bind_silent: bool,
}
struct Provider(Arc<Script>);
#[async_trait::async_trait]
impl subc_client_rs::ModuleHandler for Provider {
    async fn on_bind(
        &self,
        request: &subc_client_rs::RouteBindRequest,
    ) -> subc_client_rs::BindDecision {
        self.0.binds.lock().unwrap().push(json!({
            "identity": request.identity, "role_versions": request.role_versions, "scope": request.scope,
        }));
        if self.0.bind_silent {
            std::future::pending::<()>().await;
        }
        subc_client_rs::BindDecision::accept()
    }
    async fn handle(
        &self,
        _: subc_client_rs::RequestCtx,
        body: Vec<u8>,
    ) -> subc_client_rs::HandlerOutcome {
        let request: Value = serde_json::from_slice(&body).unwrap();
        self.0.bodies.lock().unwrap().push(body);
        if request["method"] == "role.describe" {
            assert_eq!(request, json!({"method": "role.describe", "params": {}}));
            return subc_client_rs::HandlerOutcome::Response(
                serde_json::to_vec(&self.0.describe).unwrap(),
            );
        }
        assert!(
            matches!(
                request["method"].as_str(),
                Some("compaction.setup" | "view.get" | "compaction.ride")
            ),
            "not a tool-call envelope: {request}"
        );
        self.0.seen.notify_one();
        let reply = self
            .0
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("no extra calls or retries");
        match reply {
            Reply::Json(value) => {
                subc_client_rs::HandlerOutcome::Response(serde_json::to_vec(&value).unwrap())
            }
            Reply::Refuse(code) => subc_client_rs::HandlerOutcome::Error {
                code: code.into(),
                message: "scripted refusal".into(),
            },
            Reply::Silent => std::future::pending().await,
            Reply::Held(answer) => {
                let answer = answer.await.expect("the test answers");
                subc_client_rs::HandlerOutcome::Response(serde_json::to_vec(&answer).unwrap())
            }
        }
    }
}

struct Serving {
    plane: Arc<SubcCompactionPlane>,
    conn: Arc<broca_subc::SubcConnection>,
    script: Arc<Script>,
    bind: BindIdentity,
    scope: Option<broca_protocol::SessionScope>,
    serve: Vec<tokio::task::JoinHandle<()>>,
    _rig: Rig,
}
impl Drop for Serving {
    fn drop(&mut self) {
        for serve in &self.serve {
            serve.abort();
        }
    }
}
async fn start(tag: &str, replies: Vec<Reply>, description: Value, bind_silent: bool) -> Serving {
    start_with_scope(tag, replies, description, bind_silent, false).await
}
async fn start_with_scope(
    tag: &str,
    replies: Vec<Reply>,
    description: Value,
    bind_silent: bool,
    scoped: bool,
) -> Serving {
    use subc_protocol::manifest::{Concurrency, ModuleManifest, ProviderRole};
    let (rig, conn, scope) = if scoped {
        let (rig, conn, scope) = super::common::role_scope::start(tag).await;
        (rig, conn, Some(scope))
    } else {
        let mut rig = Rig::start_with_modules(tag, vec![])
            .await
            .expect("real ck-subc required");
        let conn = Arc::new(rig.connect().await);
        (rig, conn, None)
    };
    let script = Arc::new(Script {
        describe: description,
        replies: Mutex::new(replies.into()),
        binds: Mutex::new(vec![]),
        bodies: Mutex::new(vec![]),
        seen: tokio::sync::Notify::new(),
        bind_silent,
    });
    let mut serves = Vec::new();
    for provider in ["compaction-test", "compaction-other"] {
        let manifest = ModuleManifest::builder(provider, env!("CARGO_PKG_VERSION"))
            .provides(vec![ProviderRole::ToolProvider {
                tools: vec![],
                identity_scope: vec![],
                concurrency: Concurrency::ModuleManaged,
                emits_push: false,
                sub_supervises: false,
            }])
            .build();
        let (_, serve) = subc_client_rs::serve_with_handle(
            &rig.connection_file,
            manifest,
            Provider(script.clone()),
        )
        .await
        .unwrap();
        serves.push(tokio::spawn(async move {
            serve
                .await
                .expect("scripted compaction provider serve loop");
        }));
    }
    let bind = BindIdentity::new(&rig.dir, "broca", "ses_01J9Z");
    Serving {
        plane: Arc::new(SubcCompactionPlane::new(conn.clone())),
        conn,
        script,
        bind,
        scope,
        serve: serves,
        _rig: rig,
    }
}
fn setup(bind: &BindIdentity) -> SetupRequest {
    let mut request = fixture("setup.json")["requests"][0]["request"].clone();
    request["session"] = json!(bind.session);
    request["harness"] = json!(bind.harness);
    serde_json::from_value(request).unwrap()
}
/// A `ready` Setup answer with nothing this build drops on decode, so it re-encodes to the
/// same JSON.
fn ready() -> Value {
    fixture("setup.json")["answers"][1]["answer"].clone()
}
fn bind_count(serving: &Serving) -> usize {
    serving.script.binds.lock().unwrap().len()
}
fn op_count(serving: &Serving, method: &str) -> usize {
    serving
        .script
        .bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|body| serde_json::from_slice::<Value>(body).unwrap()["method"] == method)
        .count()
}
async fn setup_ok(serving: &Serving) -> bool {
    serving
        .plane
        .setup("compaction-test", &serving.bind, None, setup(&serving.bind))
        .await
        .is_ok()
}

#[tokio::test]
async fn setup_uses_the_unscoped_role_route_and_frozen_vectors() {
    setup_role_route_and_frozen_vectors(false).await;
}

#[tokio::test]
async fn setup_uses_the_frozen_scope_and_real_harness() {
    setup_role_route_and_frozen_vectors(true).await;
}

async fn setup_role_route_and_frozen_vectors(scoped: bool) {
    let setup_vectors = fixture("setup.json");
    let replies = setup_vectors["requests"]
        .as_array()
        .unwrap()
        .iter()
        .map(|_| Reply::Json(ready()))
        .collect();
    let serving = start_with_scope(
        if scoped {
            "compaction-wire-scoped"
        } else {
            "compaction-wire"
        },
        replies,
        describe(),
        false,
        scoped,
    )
    .await;
    let mut expected = vec![];
    for vector in setup_vectors["requests"].as_array().unwrap() {
        let request: SetupRequest = serde_json::from_value(vector["request"].clone()).unwrap();
        let answer = serving
            .plane
            .setup(
                "compaction-test",
                &serving.bind,
                serving.scope.as_ref(),
                request,
            )
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(answer).unwrap(), ready());
        expected.push(json!({"method": "compaction.setup", "params": vector["request"]}));
    }
    assert_eq!(bind_count(&serving), 1);
    assert_eq!(op_count(&serving, "role.describe"), 1);
    let actual: Vec<Value> = serving
        .script
        .bodies
        .lock()
        .unwrap()
        .iter()
        .skip(1)
        .map(|body| serde_json::from_slice(body).unwrap())
        .collect();
    assert_eq!(
        actual, expected,
        "preset, params and composition pass through unchanged"
    );
    {
        let binds = serving.script.binds.lock().unwrap();
        // The route carries the session's real identity, the one Setup reports, not the
        // tool-module `runner` harness: a provider calls back about the conversation under it.
        assert_eq!(
            binds[0]["identity"]["harness"], serving.bind.harness,
            "a compaction route must not present the tool-module harness"
        );
        assert_eq!(binds[0]["identity"]["session"], serving.bind.session);
        // Wire identity carries only harness/session; project attribution belongs to scope.
        assert_eq!(
            binds[0]["identity"],
            json!({"harness": serving.bind.harness, "session": serving.bind.session}),
            "a compaction route must not carry a project folder"
        );
        assert_eq!(
            binds[0]["role_versions"],
            json!({"compaction-provider": "v1"})
        );
        assert_scope(&binds[0], serving.scope.as_ref());
    }
    serving.plane.close_session_routes(&serving.bind).await;
}

fn assert_scope(bind: &Value, scope: Option<&broca_protocol::SessionScope>) {
    if let Some(scope) = scope {
        assert_eq!(bind["scope"]["owner"], json!(scope.owner));
        assert_eq!(bind["scope"]["ref"], scope.scope_ref);
        assert_eq!(bind["scope"]["scope_epoch"], scope.scope_epoch);
    } else {
        assert!(bind.get("scope").is_none_or(Value::is_null));
    }
}

#[tokio::test]
async fn admission_compaction_discovery_uses_the_frozen_scope() {
    use broca_fetch_plan::Fetcher;
    let serving = start_with_scope(
        "compaction-admission-scope",
        vec![],
        describe(),
        false,
        true,
    )
    .await;
    let fetcher = broca_subc::SubcPlanFetcher::new(
        serving.conn.clone(),
        serving.bind.clone(),
        serving.scope.clone(),
    );
    assert!(matches!(
        fetcher
            .describe_compaction("compaction-test")
            .await
            .unwrap(),
        broca_fetch_plan::DescribeAnswer::Answered(_)
    ));
    assert_eq!(op_count(&serving, "compaction.setup"), 0);
    assert_scope(
        &serving.script.binds.lock().unwrap()[0],
        serving.scope.as_ref(),
    );
    fetcher.close().await;
}

#[tokio::test]
async fn scoped_compaction_open_names_scope_not_carrier_without_unscoped_fallback() {
    use broca_fetch_plan::Fetcher;
    let serving = start_with_scope(
        "compaction-carrier-refusal",
        vec![],
        describe(),
        false,
        true,
    )
    .await;
    let mut scope = serving.scope.clone().unwrap();
    scope.scope_ref = "denied-scope".into();
    let fetcher = broca_subc::SubcPlanFetcher::new(
        serving.conn.clone(),
        serving.bind.clone(),
        Some(scope.clone()),
    );
    assert!(
        matches!(fetcher.describe_compaction("compaction-test").await,
        Err(broca_fetch_plan::FetchError::Refused { code, retryable: false, .. }) if code == "scope_not_carrier")
    );
    assert!(serving
        .plane
        .setup(
            "compaction-test",
            &serving.bind,
            Some(&scope),
            setup(&serving.bind)
        )
        .await
        .is_err());
    assert_eq!(
        bind_count(&serving),
        0,
        "no unscoped fallback reaches the provider"
    );
    assert!(serving.script.bodies.lock().unwrap().is_empty());
    assert!(broca_subc::scoped_role_route_refusals()["scope_not_carrier"] >= 2);
    fetcher.close().await;
}

#[tokio::test]
async fn role_cache_separates_scopes_from_each_other_and_unscoped_routes() {
    let serving = start_with_scope(
        "compaction-scope-cache",
        (0..5).map(|_| Reply::Json(ready())).collect(),
        describe(),
        false,
        true,
    )
    .await;
    let mut other = serving.scope.clone().unwrap();
    other.scope_ref = "other-scope".into();
    for scope in [
        serving.scope.as_ref(),
        Some(&other),
        None,
        Some(&other),
        serving.scope.as_ref(),
    ] {
        serving
            .plane
            .setup(
                "compaction-test",
                &serving.bind,
                scope,
                setup(&serving.bind),
            )
            .await
            .unwrap();
    }
    {
        let binds = serving.script.binds.lock().unwrap();
        assert_eq!(binds.len(), 3);
        for (bind, scope) in binds
            .iter()
            .zip([serving.scope.as_ref(), Some(&other), None])
        {
            assert_scope(bind, scope);
        }
    }
    serving.plane.close_session_routes(&serving.bind).await;
    serving
        .script
        .replies
        .lock()
        .unwrap()
        .push_back(Reply::Json(ready()));
    serving
        .plane
        .setup(
            "compaction-test",
            &serving.bind,
            Some(&other),
            setup(&serving.bind),
        )
        .await
        .unwrap();
    assert_eq!(
        bind_count(&serving),
        4,
        "retirement closes every scope slot"
    );
}

#[tokio::test]
async fn route_slots_are_isolated_by_session_harness_root_and_provider() {
    let serving = start(
        "compaction-isolation",
        (0..6).map(|_| Reply::Json(ready())).collect(),
        describe(),
        false,
    )
    .await;
    let mut keys = vec![serving.bind.clone(); 5];
    keys[1].session = "other-session".into();
    keys[2].harness = "other-harness".into();
    keys[3].project_root = serving._rig.dir.join("other-root");
    for (index, bind) in keys.iter().enumerate() {
        let provider = if index == 4 {
            "compaction-other"
        } else {
            "compaction-test"
        };
        serving
            .plane
            .setup(provider, bind, None, setup(bind))
            .await
            .unwrap();
    }
    assert!(setup_ok(&serving).await);
    assert_eq!(bind_count(&serving), 5);
    assert_eq!(op_count(&serving, "role.describe"), 5);
}

#[tokio::test]
async fn setup_refuses_mismatched_caller_identity_before_opening_a_route() {
    let serving = start("compaction-identity", vec![], describe(), false).await;
    for mismatch in ["session", "harness"] {
        let mut request = serde_json::to_value(setup(&serving.bind)).unwrap();
        request[mismatch] = json!("wrong");
        assert!(serving
            .plane
            .setup(
                "compaction-test",
                &serving.bind,
                None,
                serde_json::from_value(request).unwrap()
            )
            .await
            .is_err());
    }
    assert_eq!(bind_count(&serving), 0);
    assert!(serving.script.bodies.lock().unwrap().is_empty());
}

/// A compaction route is bound to one session, the caller's own, and names the same session
/// and harness Setup reports. A Setup naming a different session (or harness) is refused before
/// it reaches the provider even while that session's route is open and cached, so the provider
/// never sees a single-session route carrying a Setup for another session.
#[tokio::test]
async fn an_open_session_route_never_carries_a_setup_for_another_session() {
    let serving = start(
        "compaction-route-session",
        vec![Reply::Json(ready())],
        describe(),
        false,
    )
    .await;
    let accepted = serde_json::to_value(setup(&serving.bind)).unwrap();
    assert!(serving
        .plane
        .setup("compaction-test", &serving.bind, None, setup(&serving.bind))
        .await
        .is_ok());
    {
        let binds = serving.script.binds.lock().unwrap();
        assert_eq!(binds.len(), 1);
        assert_eq!(binds[0]["identity"]["session"], accepted["session"]);
        assert_eq!(binds[0]["identity"]["harness"], accepted["harness"]);
    }
    let sent = serving.script.bodies.lock().unwrap().len();
    for mismatch in ["session", "harness"] {
        let mut request = serde_json::to_value(setup(&serving.bind)).unwrap();
        request[mismatch] = json!("another");
        assert!(serving
            .plane
            .setup(
                "compaction-test",
                &serving.bind,
                None,
                serde_json::from_value(request).unwrap()
            )
            .await
            .is_err());
    }
    assert_eq!(bind_count(&serving), 1, "no route opened for the mismatch");
    assert_eq!(
        serving.script.bodies.lock().unwrap().len(),
        sent,
        "a Setup for another session reached the provider"
    );
    serving.plane.close_session_routes(&serving.bind).await;
}

/// `view.get` and `compaction.ride` go out on the same role route as Setup, as
/// `{method, params}` with the request unchanged, and decode the provider's answer. A request
/// naming a session other than the caller's is never sent.
#[tokio::test]
async fn view_get_and_ride_use_the_role_route_and_only_the_callers_session() {
    view_get_and_ride_role_route(false).await;
}

#[tokio::test]
async fn view_get_and_ride_use_the_frozen_scope() {
    view_get_and_ride_role_route(true).await;
}

async fn view_get_and_ride_role_route(scoped: bool) {
    use broca_core::compaction_provider::{
        lineage::MessageRef,
        notice::ViewReady,
        ride::{RideAnswer, RideCause, RideRequest},
        view::{CompactionView, ViewGetAnswer, ViewGetRequest, ViewRange},
    };
    let serving = start_with_scope(
        if scoped {
            "compaction-view-ride-scoped"
        } else {
            "compaction-view-ride"
        },
        vec![],
        describe(),
        false,
        scoped,
    )
    .await;
    let session_ref = broca_core::session_refs::agent_session_ref(&serving.bind);
    let view = CompactionView::new(
        &session_ref,
        2,
        "lineage",
        MessageRef {
            ordinal: 0,
            mid: "m0".into(),
        },
        vec![ViewRange::replace(
            0,
            1,
            json!([{"role":"user","content":[{"type":"text","text":"summary"}]}]).to_string(),
        )],
    );
    serving.script.replies.lock().unwrap().extend([
        Reply::Json(serde_json::to_value(ViewGetAnswer::view(view.clone())).unwrap()),
        Reply::Json(serde_json::to_value(RideAnswer::nothing()).unwrap()),
    ]);
    let get = ViewGetRequest::for_ready(&ViewReady::for_view(&view));
    let answer = serving
        .plane
        .view_get(
            "compaction-test",
            &serving.bind,
            serving.scope.as_ref(),
            get.clone(),
        )
        .await
        .unwrap();
    assert_eq!(answer, ViewGetAnswer::view(view));
    let ride = RideRequest::new(&session_ref, RideCause::ModelChange, 2_000);
    let answer = serving
        .plane
        .ride(
            "compaction-test",
            &serving.bind,
            serving.scope.as_ref(),
            ride.clone(),
        )
        .await
        .unwrap();
    assert_eq!(answer, RideAnswer::nothing());
    let sent: Vec<Value> = serving
        .script
        .bodies
        .lock()
        .unwrap()
        .iter()
        .skip(1)
        .map(|body| serde_json::from_slice(body).unwrap())
        .collect();
    assert_eq!(
        sent,
        vec![
            json!({"method": "view.get", "params": get}),
            json!({"method": "compaction.ride", "params": ride}),
        ]
    );
    assert_eq!(bind_count(&serving), 1, "one route serves every op");
    assert_scope(
        &serving.script.binds.lock().unwrap()[0],
        serving.scope.as_ref(),
    );

    let other = "0123456789abcdef0123456789abcdef";
    assert_ne!(other, session_ref);
    let mut foreign = get;
    foreign.session_ref = other.into();
    assert!(serving
        .plane
        .view_get("compaction-test", &serving.bind, None, foreign)
        .await
        .is_err());
    assert!(serving
        .plane
        .ride(
            "compaction-test",
            &serving.bind,
            None,
            RideRequest::new(other, RideCause::ModelChange, 2_000)
        )
        .await
        .is_err());
    assert_eq!(serving.script.bodies.lock().unwrap().len(), 3, "never sent");
}

#[tokio::test]
async fn incomplete_role_discovery_never_calls_setup() {
    for (index, vector) in fixture("role-describe.json")["refused"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
    {
        let serving = start(
            &format!("compaction-discovery-{index}"),
            vec![],
            vector["answer"].clone(),
            false,
        )
        .await;
        assert!(serving
            .plane
            .setup("compaction-test", &serving.bind, None, setup(&serving.bind))
            .await
            .is_err());
        assert!(!setup_ok(&serving).await);
        assert_eq!(op_count(&serving, "compaction.setup"), 0);
        assert_eq!(
            bind_count(&serving),
            2,
            "bad discovery invalidates the route"
        );
    }
}

#[tokio::test]
async fn unknown_answer_tags_are_failed_calls_and_invalidate_the_route() {
    let serving = start(
        "compaction-unknown",
        vec![
            Reply::Json(json!({"answer": "future-setup", "request_id": "cr-000001"})),
            Reply::Json(json!({"answer": "future-setup", "request_id": "cr-000002"})),
            Reply::Json(ready()),
        ],
        describe(),
        false,
    )
    .await;
    assert!(serving
        .plane
        .setup("compaction-test", &serving.bind, None, setup(&serving.bind))
        .await
        .is_err());
    assert!(!setup_ok(&serving).await);
    assert!(setup_ok(&serving).await);
    assert_eq!(bind_count(&serving), 3);
    assert_eq!(op_count(&serving, "role.describe"), 3);
    assert_eq!(op_count(&serving, "compaction.setup"), 3);
}

#[tokio::test]
async fn role_refuse_answers_are_returned_but_transport_refusals_are_not_retried() {
    let setup_refuse = fixture("setup.json")["answers"][4]["answer"].clone();
    let serving = start(
        "compaction-refuse",
        vec![
            Reply::Json(setup_refuse.clone()),
            Reply::Refuse("transient"),
            Reply::Json(ready()),
        ],
        describe(),
        false,
    )
    .await;
    let answer = serving
        .plane
        .setup("compaction-test", &serving.bind, None, setup(&serving.bind))
        .await
        .unwrap();
    assert_eq!(serde_json::to_value(answer).unwrap(), setup_refuse);
    assert_eq!(bind_count(&serving), 1);
    assert!(!setup_ok(&serving).await);
    assert_eq!(
        op_count(&serving, "compaction.setup"),
        2,
        "no retry of the issued request"
    );
    assert!(setup_ok(&serving).await);
    assert_eq!(bind_count(&serving), 2);
}

#[tokio::test]
async fn deadline_bounds_route_open_queueing_and_silent_provider_calls() {
    let serving = start("compaction-bind-deadline", vec![], describe(), true).await;
    let plane = serving.plane.clone();
    let bind = serving.bind.clone();
    let deadline = Instant::now() + Duration::from_secs(10);
    let request = tokio::spawn(async move {
        plane
            .setup_with_deadline("compaction-test", &bind, None, setup(&bind), deadline)
            .await
    });
    broca_test_support::wait_until("silent compaction bind reached", || async {
        if bind_count(&serving) == 1 {
            Ok(())
        } else {
            Err("bind not received".into())
        }
    })
    .await;
    // Let real socket traffic reach the provider before controlling only the deadline clock.
    tokio::time::pause();
    tokio::time::advance(deadline.saturating_duration_since(Instant::now())).await;
    let result = broca_test_support::event_timeout("compaction bind expiry", request, || {
        "silent bind".into()
    })
    .await
    .unwrap()
    .unwrap();
    tokio::time::resume();
    assert!(result.is_err());
    assert_eq!(op_count(&serving, "compaction.setup"), 0);

    let serving = start(
        "compaction-call-deadline",
        vec![Reply::Silent, Reply::Silent, Reply::Json(ready())],
        describe(),
        false,
    )
    .await;
    let plane = serving.plane.clone();
    let bind = serving.bind.clone();
    let deadline = Instant::now() + Duration::from_secs(10);
    let request = tokio::spawn(async move {
        plane
            .setup_with_deadline("compaction-test", &bind, None, setup(&bind), deadline)
            .await
    });
    broca_test_support::wait_until("silent compaction setup reached", || async {
        if op_count(&serving, "compaction.setup") == 1 {
            Ok(())
        } else {
            Err("setup not received".into())
        }
    })
    .await;
    tokio::time::pause();
    tokio::time::advance(deadline.saturating_duration_since(Instant::now())).await;
    let result = broca_test_support::event_timeout("compaction call expiry", request, || {
        "silent setup".into()
    })
    .await
    .unwrap()
    .unwrap();
    tokio::time::resume();
    assert!(result.is_err());

    let plane = serving.plane.clone();
    let bind = serving.bind.clone();
    let blocked = tokio::spawn(async move {
        plane
            .setup_with_deadline(
                "compaction-test",
                &bind,
                None,
                setup(&bind),
                Instant::now() + Duration::from_secs(30),
            )
            .await
    });
    broca_test_support::wait_until("second silent compaction setup reached", || async {
        if op_count(&serving, "compaction.setup") == 2 {
            Ok(())
        } else {
            Err("second setup not received".into())
        }
    })
    .await;
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut queued = Box::pin(serving.plane.setup_with_deadline(
        "compaction-test",
        &serving.bind,
        None,
        setup(&serving.bind),
        deadline,
    ));
    assert!(futures::poll!(&mut queued).is_pending());
    tokio::time::pause();
    tokio::time::advance(deadline.saturating_duration_since(Instant::now())).await;
    let result = broca_test_support::event_timeout("queued compaction expiry", queued, || {
        "route busy".into()
    })
    .await
    .unwrap();
    tokio::time::resume();
    assert!(result.is_err());
    assert_eq!(
        op_count(&serving, "compaction.setup"),
        2,
        "queued request must expire before dispatch"
    );
    blocked.abort();
    assert!(blocked.await.unwrap_err().is_cancelled());
    assert!(setup_ok(&serving).await);
    assert_eq!(
        bind_count(&serving),
        3,
        "timeouts and cancelled calls rediscover"
    );
}

/// One call of the current contract, as a run makes it: a ride waits as long as its own
/// `deadline_ms`, every other call two seconds.
fn call(serving: &Serving, method: &'static str, params: Value) -> Call {
    let plane = serving.plane.clone();
    let bind = serving.bind.clone();
    tokio::spawn(async move {
        use broca_core::compaction_v2::runtime::{BoundPlane, Plane};
        let bound = BoundPlane {
            plane: Some(&*plane),
            provider: "compaction-test",
            bind: &bind,
            scope: None,
        };
        bound
            .call(method, params)
            .await
            .map(|answer| serde_json::from_str(answer.get()).unwrap())
    })
}
type Call = tokio::task::JoinHandle<Result<Value, broca_core::compaction_v2::runtime::CallError>>;

/// Lets `waited` pass on a paused clock once the provider has received its `calls`th `method`
/// call. Whether `call` has ended by then.
async fn ended_after(
    serving: &Serving,
    method: &str,
    calls: usize,
    call: &Call,
    waited: Duration,
) -> bool {
    broca_test_support::wait_until("the compaction call reached the provider", || async {
        match op_count(serving, method) {
            count if count == calls => Ok(()),
            count => Err(format!("{count} calls received")),
        }
    })
    .await;
    // The sockets needed the real clock until here; only the call's own deadline is tested.
    tokio::time::pause();
    tokio::time::advance(waited).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    let ended = call.is_finished();
    tokio::time::resume();
    ended
}

/// The provider is told how long broca waits for a ride, and an answer it sends within that time
/// is used: after 5 of the usual 15 seconds, and after 20 of the 30 an expired cache allows.
#[tokio::test]
async fn a_ride_is_waited_for_as_long_as_its_request_says() {
    use broca_core::compaction_v2::runtime::{COLD_RIDE_DEADLINE, RIDE_DEADLINE};
    let serving = start("compaction-ride-wait", vec![], describe(), false).await;
    for (index, (deadline, answered_after)) in [
        (RIDE_DEADLINE, Duration::from_secs(5)),
        (COLD_RIDE_DEADLINE, Duration::from_secs(20)),
    ]
    .into_iter()
    .enumerate()
    {
        let (answer, held) = tokio::sync::oneshot::channel();
        serving
            .script
            .replies
            .lock()
            .unwrap()
            .push_back(Reply::Held(held));
        let params = json!({"deadline_ms": deadline.as_millis() as u64});
        let ride = call(&serving, "compaction.ride", params);
        assert!(
            !ended_after(
                &serving,
                "compaction.ride",
                index + 1,
                &ride,
                answered_after
            )
            .await,
            "a ride of {deadline:?} was given up after {answered_after:?}"
        );
        answer.send(json!({"answer": "nothing"})).unwrap();
        let answered = broca_test_support::wait_for("the ride's answer", ride, || {
            format!("a ride of {deadline:?}")
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(answered, json!({"answer": "nothing"}));
    }
}

/// The longer rides leave Setup alone: without an answer it is given up after two seconds.
#[tokio::test]
async fn an_unanswered_setup_is_given_up_after_two_seconds() {
    let serving = start(
        "compaction-setup-wait",
        vec![Reply::Silent],
        describe(),
        false,
    )
    .await;
    let setup = call(&serving, "compaction.setup", json!({}));
    let waited = Duration::from_secs(2);
    assert!(
        ended_after(&serving, "compaction.setup", 1, &setup, waited).await,
        "Setup still waits after {waited:?}"
    );
    assert!(setup.await.unwrap().is_err());
}
