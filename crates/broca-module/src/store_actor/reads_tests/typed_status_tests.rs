//! Checks for the typed store read boundary and its use by `StoreRead`'s seven status reads.

use super::*;
use crate::serve::ServeError;
use crate::store_reads::query::{self, Query};
use crate::store_status::StoreRead;
use broca_protocol::{BindPrincipal, ErrorClass};

fn assert_mismatch(error: ServeError) {
    match error {
        ServeError::Open(message, class) => {
            assert_eq!(
                message, "a store read was answered with another read's reply",
                "the mismatch keeps today's text"
            );
            assert_eq!(
                class,
                Some(ErrorClass::Permanent),
                "a reply mismatch is permanent"
            );
        }
        other => panic!("a wrong raw reply is a ServeError::Open mismatch, got {other:?}"),
    }
}

macro_rules! check_wrong {
    ($question:ty, $reply:expr) => {
        assert_mismatch(
            <$question as Query>::check_reply($reply)
                .err()
                .expect("a wrong raw reply is refused"),
        );
    };
}

#[test]
fn wrong_raw_replies_are_permanent_internal_mismatches() {
    check_wrong!(
        query::RunStatus,
        StoreReadReply::SendStatus(Err(ServeError::UnknownSend))
    );
    check_wrong!(query::DurableView, StoreReadReply::Baseline(Ok(None)));
    check_wrong!(
        query::DurableView,
        StoreReadReply::SendStatus(Err(ServeError::UnknownSend))
    );
    check_wrong!(
        query::RunAdmission,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::RunStatusReply,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::RunResult,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::RunToolCalls,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::SendStatus,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::Head,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::Page,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::Entries,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::AuthorizationOwnership,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::AuthorizationChecks,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::AuthorizationRead,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::AuthorizationSubmissionSender,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::Compaction,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::HistoryHead,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::Media,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::UploadLink,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::TagLocation,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::WritingView,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::RequestShowed,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::RunManifest,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::OutputRefNamespace,
        StoreReadReply::Baseline(Ok(None))
    );
    check_wrong!(
        query::PlanChange,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::PlanIdentities,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::Baseline,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::PlanView,
        StoreReadReply::OutputRefNamespace("other".into())
    );
    check_wrong!(
        query::HeldCalls,
        StoreReadReply::OutputRefNamespace("other".into())
    );
}

#[test]
fn questions_build_their_named_requests_and_keep_inner_results() {
    let run = RunId("run-7".into());
    let principal = Some(BindPrincipal::Reserved {
        module_id: "reader".into(),
    });

    macro_rules! same_raw {
        ($question:expr, $raw:expr) => {
            assert_eq!(
                format!("{:?}", ($question).into_request()),
                format!("{:?}", $raw),
                "question converts to its raw request"
            );
        };
    }

    same_raw!(
        query::RunAdmission(run.clone()),
        StoreReadRequest::RunAdmission(run.clone())
    );
    same_raw!(
        query::RunStatus(run.clone()),
        StoreReadRequest::RunStatus(run.clone())
    );
    same_raw!(
        query::RunStatusReply(run.clone()),
        StoreReadRequest::RunStatusReply(run.clone())
    );
    same_raw!(
        query::RunResult(run.clone()),
        StoreReadRequest::RunResult(run.clone())
    );
    same_raw!(
        query::RunToolCalls(cortexkit_role_llm_runner::tool_calls::ToolCallsRequest::new("run-7")),
        StoreReadRequest::RunToolCalls(
            cortexkit_role_llm_runner::tool_calls::ToolCallsRequest::new("run-7")
        )
    );
    same_raw!(
        query::SendStatus {
            assigned: Some(run.clone()),
            send_id: "send-7".into(),
            principal: principal.clone(),
            include_replaced: false,
            recheck_access: false,
        },
        StoreReadRequest::SendStatus {
            assigned: Some(run.clone()),
            send_id: "send-7".into(),
            principal: principal.clone(),
            include_replaced: false,
            recheck_access: false,
        }
    );
    same_raw!(query::Head, StoreReadRequest::Head);
    same_raw!(
        query::Page(PageRequest {
            limit: Some(7),
            ..PageRequest::default()
        }),
        StoreReadRequest::Page(PageRequest {
            limit: Some(7),
            ..PageRequest::default()
        })
    );
    same_raw!(
        query::Entries { from: 3, limit: 17 },
        StoreReadRequest::Entries { from: 3, limit: 17 }
    );
    same_raw!(
        query::AuthorizationOwnership,
        StoreReadRequest::AuthorizationOwnership
    );
    same_raw!(
        query::AuthorizationChecks,
        StoreReadRequest::AuthorizationChecks
    );
    same_raw!(
        query::AuthorizationRead(crate::reader_admission::ReadAccess {
            principal: None,
            op: "run.status".into(),
            send: None,
            run: None,
        }),
        StoreReadRequest::AuthorizationRead(crate::reader_admission::ReadAccess {
            principal: None,
            op: "run.status".into(),
            send: None,
            run: None,
        })
    );
    same_raw!(
        query::AuthorizationSubmissionSender("sub-7".into()),
        StoreReadRequest::AuthorizationSubmissionSender("sub-7".into())
    );
    same_raw!(
        query::Compaction {
            key: BindIdentity::new("/project", "harness", "session"),
            caller: Some("caller-7".into()),
            method: "session.entries".into(),
            params: serde_json::value::RawValue::from_string("{}".into()).unwrap(),
        },
        StoreReadRequest::Compaction {
            key: BindIdentity::new("/project", "harness", "session"),
            caller: Some("caller-7".into()),
            method: "session.entries".into(),
            params: serde_json::value::RawValue::from_string("{}".into()).unwrap(),
        }
    );
    same_raw!(
        query::HistoryHead {
            mid: Some("m7".into()),
        },
        StoreReadRequest::HistoryHead {
            mid: Some("m7".into()),
        }
    );
    let settled = crate::store_status::SettledRuns::default();
    let generation = settled.media_generation("media-test");
    same_raw!(
        query::Media {
            sha256: "abc123".into(),
            generation: generation.clone(),
        },
        StoreReadRequest::Media {
            sha256: "abc123".into(),
            generation,
        }
    );
    let upload = crate::upload_links::UploadTag("upload".into());
    same_raw!(
        query::UploadLink(upload.clone()),
        StoreReadRequest::UploadLink(upload)
    );
    same_raw!(query::TagLocation(42), StoreReadRequest::TagLocation(42));
    same_raw!(
        query::WritingView { ordinal: 19 },
        StoreReadRequest::WritingView { ordinal: 19 }
    );
    same_raw!(
        query::RequestShowed { reply: 11, tag: 23 },
        StoreReadRequest::RequestShowed { reply: 11, tag: 23 }
    );
    same_raw!(
        query::RunManifest(run.clone()),
        StoreReadRequest::RunManifest(run.clone())
    );
    same_raw!(
        query::OutputRefNamespace,
        StoreReadRequest::OutputRefNamespace
    );
    same_raw!(
        query::PlanChange {
            generation: Some(5),
            send_id: Some("send-plan".into()),
        },
        StoreReadRequest::PlanChange {
            generation: Some(5),
            send_id: Some("send-plan".into()),
        }
    );
    same_raw!(query::PlanIdentities, StoreReadRequest::PlanIdentities);
    same_raw!(query::Baseline, StoreReadRequest::Baseline);
    same_raw!(query::PlanView, StoreReadRequest::PlanView);
    same_raw!(
        query::HeldCalls {
            call_keys: vec!["call-7".into()],
        },
        StoreReadRequest::HeldCalls {
            call_keys: vec!["call-7".into()],
        }
    );
    same_raw!(
        query::DurableView("typed-test"),
        StoreReadRequest::DurableView("typed-test")
    );

    assert!(matches!(
        query::RunStatus::check_reply(StoreReadReply::RunStatus(Err(ServeError::UnknownSession))),
        Ok(Err(ServeError::UnknownSession))
    ));
    assert!(matches!(
        query::RunAdmission::check_reply(StoreReadReply::RunAdmission(Ok(None))),
        Ok(Ok(None))
    ));
    match query::Baseline::check_reply(StoreReadReply::Baseline(Err("baseline failed".into()))) {
        Ok(Err(message)) => assert_eq!(message, "baseline failed"),
        _ => panic!("Baseline keeps its inner String error"),
    }
    match query::PlanChange::check_reply(StoreReadReply::PlanChange(Err("plan failed".into()))) {
        Ok(Err(message)) => assert_eq!(message, "plan failed"),
        _ => panic!("PlanChange keeps its inner String error"),
    }
    match query::OutputRefNamespace::check_reply(StoreReadReply::OutputRefNamespace("ns".into())) {
        Ok(namespace) => assert_eq!(namespace, "ns"),
        Err(_) => panic!("OutputRefNamespace answers a plain String"),
    }
    assert!(matches!(
        query::AuthorizationRead::check_reply(StoreReadReply::AuthorizationRead(Ok(()))),
        Ok(Ok(()))
    ));
}

/// Layers of the typed runtime method stay apart on a missing session, an absent admission, and a
/// reply that carries an inner error.
#[tokio::test]
async fn typed_read_keeps_outer_and_inner_layers_apart() {
    let empty = module(Vec::new()).await;
    let empty_runtime = empty.runtime();
    let missing = RunId("never-committed".into());
    assert!(matches!(
        empty_runtime
            .read(
                &empty.registry,
                &empty.key,
                query::RunAdmission(missing.clone()),
            )
            .await,
        Ok(None)
    ));
    assert!(matches!(
        empty_runtime
            .read(
                &empty.registry,
                &empty.key,
                query::RunStatus(missing.clone())
            )
            .await,
        Ok(None)
    ));
    assert!(matches!(
        empty_runtime
            .read(&empty.registry, &empty.key, query::Baseline)
            .await,
        Ok(None)
    ));
    empty.registry.stop_and_seal().await;

    let m = module(vec![text_step("a1", "one")]).await;
    active(
        m.send_keyed("r1", "first", SendKey::SendId("k1".into()))
            .await,
    );
    m.in_step("r1", 1).await;
    m.gate.notify_one();
    m.ended("r1", "completed").await;
    m.close().await;

    let runtime = m.runtime();
    let absent = RunId("no-such-run".into());
    match runtime
        .read(&m.registry, &m.key, query::RunAdmission(absent.clone()))
        .await
    {
        Ok(Some(Ok(None))) => {}
        other => panic!(
            "an absent admission in an existing session is Ok(Some(Ok(None))), got {other:?}"
        ),
    }
    match runtime
        .read(&m.registry, &m.key, query::RunResult(absent.clone()))
        .await
    {
        Ok(Some(Err(ServeError::UnknownRun(id)))) => assert_eq!(id, "no-such-run"),
        other => {
            panic!("a matching reply's inner error is Ok(Some(Err(..))), got {other:?}")
        }
    }

    // The typed answers equal the raw replies' payloads, and DurableView maps to Position.
    let typed_status = runtime
        .read(&m.registry, &m.key, query::RunStatus(run_id("r1")))
        .await
        .expect("run status outer read")
        .expect("existing session");
    let raw_status = runtime
        .read_raw(
            &m.registry,
            &m.key,
            StoreReadRequest::RunStatus(run_id("r1")),
        )
        .await
        .expect("raw run status outer read")
        .expect("existing session");
    assert_eq!(
        shape(StoreReadReply::RunStatus(typed_status)),
        shape(raw_status),
        "typed run status payload is unchanged"
    );

    let typed_ns = runtime
        .read(&m.registry, &m.key, query::OutputRefNamespace)
        .await
        .expect("namespace outer read")
        .expect("existing session");
    let raw_ns = runtime
        .read_raw(&m.registry, &m.key, StoreReadRequest::OutputRefNamespace)
        .await
        .expect("raw namespace outer read")
        .expect("existing session");
    assert_eq!(
        typed_ns,
        match raw_ns {
            StoreReadReply::OutputRefNamespace(ns) => ns,
            _ => panic!("raw namespace reply"),
        }
    );

    let typed_pos = runtime
        .read(&m.registry, &m.key, query::DurableView("typed-status-test"))
        .await
        .expect("position outer read")
        .expect("existing session");
    let raw_pos = runtime
        .read_raw(
            &m.registry,
            &m.key,
            StoreReadRequest::DurableView("typed-status-test"),
        )
        .await
        .expect("raw position outer read")
        .expect("existing session");
    assert_eq!(
        typed_pos,
        match raw_pos {
            StoreReadReply::Position(pos) => pos,
            _ => panic!("raw position reply"),
        },
        "DurableView's typed answer is the session's position"
    );
    m.registry.stop_and_seal().await;
}

fn run_id(id: &str) -> RunId {
    RunId(id.into())
}

/// A session that was left refuses a typed admission and baseline with the original outer
/// `SessionLeft` error, neither a mismatch nor an absence.
#[tokio::test]
async fn typed_reads_of_a_left_session_return_session_left() {
    use broca_records::move_fence::left::{write_left, Left, LeftSession};

    let m = module(vec![text_step("a1", "one")]).await;
    active(
        m.send_keyed("r1", "first", SendKey::SendId("k1".into()))
            .await,
    );
    m.in_step("r1", 1).await;
    m.gate.notify_one();
    m.ended("r1", "completed").await;
    m.close().await;

    let runtime = m.runtime();
    let addr = SessionAddr(broca_core::session_addr(&m.key));
    let incarnation = runtime
        .stored_incarnation(&addr)
        .unwrap()
        .expect("the session has a stored incarnation");
    let triple = m.triple();
    let mark = Left::new(
        LeftSession {
            project_root: triple.project_root,
            harness: triple.harness,
            session: triple.session,
        },
        "move-one",
        "leave-one",
        1,
        incarnation,
        true,
    );
    write_left(&m.dir, &addr.0, &mark).unwrap();

    let raw_admission = runtime
        .read_raw(
            &m.registry,
            &m.key,
            StoreReadRequest::RunAdmission(run_id("r1")),
        )
        .await;
    assert!(matches!(raw_admission, Err(ServeError::SessionLeft)));
    assert!(matches!(
        runtime
            .read(&m.registry, &m.key, query::RunAdmission(run_id("r1")),)
            .await,
        Err(ServeError::SessionLeft)
    ));

    let raw_baseline = runtime
        .read_raw(&m.registry, &m.key, StoreReadRequest::Baseline)
        .await;
    assert!(matches!(raw_baseline, Err(ServeError::SessionLeft)));
    assert!(matches!(
        runtime.read(&m.registry, &m.key, query::Baseline).await,
        Err(ServeError::SessionLeft)
    ));
    assert!(matches!(
        runtime
            .read_checked(&m.registry, &m.key, query::RunAdmission(run_id("r1")))
            .await,
        Err(ServeError::SessionLeft)
    ));

    let store_read = StoreRead::new(&runtime, &m.key, &m.registry);
    assert!(matches!(
        store_read.run_admission(&run_id("r1")).await,
        Err(ServeError::SessionLeft)
    ));
    assert!(matches!(
        store_read
            .baseline(None, &broca_protocol::SendScope::Unstamped)
            .await,
        Err(ServeError::SessionLeft)
    ));
    m.registry.stop_and_seal().await;
}

/// All seven `StoreRead` status methods keep their results when the session's creation never
/// committed, using the requested run id where an id is reported.
#[tokio::test]
async fn missing_session_keeps_the_seven_callers_results() {
    let m = module(Vec::new()).await;
    let runtime = m.runtime();
    let store_read = StoreRead::new(&runtime, &m.key, &m.registry);
    let missing = run_id("missing-42");
    let assigned = Some(missing.clone());

    assert!(matches!(store_read.run_admission(&missing).await, Ok(None)));
    assert!(matches!(
        store_read.run_status(&missing).await,
        Ok(broca_wire::RunStatusResponse::Unknown)
    ));
    let reply = store_read
        .run_status_reply(&missing)
        .await
        .expect("missing session run status reply is Ok");
    let expected: broca_wire::RunStatusReply = broca_wire::RunStatusResponse::Unknown.into();
    assert_eq!(
        serde_json::to_value(reply).unwrap(),
        serde_json::to_value(expected).unwrap(),
        "run status reply is Unknown"
    );
    match store_read.run_result(&missing).await {
        Err(ServeError::UnknownRun(id)) => assert_eq!(id, "missing-42"),
        other => panic!("run result is UnknownRun(missing-42), got {other:?}"),
    }
    match store_read
        .run_tool_calls(cortexkit_role_llm_runner::tool_calls::ToolCallsRequest::new("missing-42"))
        .await
    {
        Err(ServeError::UnknownRun(id)) => assert_eq!(id, "missing-42"),
        _ => panic!("tool calls of a missing session are UnknownRun with the requested id"),
    }
    assert!(matches!(
        store_read.send_status(assigned, "send-missing", None).await,
        Err(ServeError::UnknownSend)
    ));
    let baseline = store_read
        .baseline(None, &broca_protocol::SendScope::Unstamped)
        .await
        .expect("missing session baseline is Ok");
    assert_eq!(
        serde_json::to_value(baseline).unwrap(),
        serde_json::to_value(broca_wire::BaselineReply::not_yet()).unwrap(),
        "baseline of a missing session is not_yet"
    );
    m.registry.stop_and_seal().await;
}

struct StatusIds {
    run_id: RunId,
    send_id: String,
    assigned: Option<RunId>,
    principal: Option<BindPrincipal>,
}

impl StatusIds {
    fn for_run(run: &str, send: &str, principal: Option<BindPrincipal>) -> Self {
        Self {
            run_id: run_id(run),
            send_id: send.into(),
            assigned: Some(run_id(run)),
            principal,
        }
    }
}

/// Compares the seven reads through `StoreRead` (and `query::Baseline` for baseline) with a fresh
/// `Session::view`, both using `ids`. The caller ensures no writes happen during the comparison.
async fn compare_seven_with_fresh(m: &Module, ids: &StatusIds, when: &str) {
    let runtime = m.runtime();
    let store_read = StoreRead::new(&runtime, &m.key, &m.registry);

    let served = store_read.run_admission(&ids.run_id).await;
    let fresh = m
        .fresh(&StoreReadRequest::RunAdmission(ids.run_id.clone()))
        .await;
    assert_eq!(
        shape(StoreReadReply::RunAdmission(served)),
        shape(fresh),
        "{when}: run.admission"
    );

    let served = store_read.run_status(&ids.run_id).await;
    let fresh = m
        .fresh(&StoreReadRequest::RunStatus(ids.run_id.clone()))
        .await;
    assert_eq!(
        shape(StoreReadReply::RunStatus(served)),
        shape(fresh),
        "{when}: run.status"
    );

    let served = store_read.run_status_reply(&ids.run_id).await;
    let fresh = m
        .fresh(&StoreReadRequest::RunStatusReply(ids.run_id.clone()))
        .await;
    assert_eq!(
        shape(StoreReadReply::RunStatusReply(served)),
        shape(fresh),
        "{when}: run.status reply"
    );

    let served = store_read.run_result(&ids.run_id).await;
    let fresh = m
        .fresh(&StoreReadRequest::RunResult(ids.run_id.clone()))
        .await;
    assert_eq!(
        shape(StoreReadReply::RunResult(served)),
        shape(fresh),
        "{when}: run.result"
    );

    let served = store_read
        .run_tool_calls(
            cortexkit_role_llm_runner::tool_calls::ToolCallsRequest::new(ids.run_id.0.as_str()),
        )
        .await;
    let fresh = m
        .fresh(&StoreReadRequest::RunToolCalls(
            cortexkit_role_llm_runner::tool_calls::ToolCallsRequest::new(ids.run_id.0.as_str()),
        ))
        .await;
    assert_eq!(
        shape(StoreReadReply::RunToolCalls(served)),
        shape(fresh),
        "{when}: run.tool_calls"
    );

    let served = store_read
        .send_status(ids.assigned.clone(), &ids.send_id, ids.principal.as_ref())
        .await;
    let fresh = m
        .fresh(&StoreReadRequest::SendStatus {
            include_replaced: false,
            recheck_access: false,
            assigned: ids.assigned.clone(),
            send_id: ids.send_id.clone(),
            principal: ids.principal.clone(),
        })
        .await;
    assert_eq!(
        shape(StoreReadReply::SendStatus(served)),
        shape(fresh),
        "{when}: send.status"
    );

    let served = runtime
        .read(&m.registry, &m.key, query::Baseline)
        .await
        .expect("baseline outer read is served")
        .expect("the session exists");
    let fresh = m.fresh(&StoreReadRequest::Baseline).await;
    assert_eq!(
        shape(StoreReadReply::Baseline(served)),
        shape(fresh),
        "{when}: query::Baseline"
    );
}

async fn stored_position(m: &Module) -> broca_session_store::session::Position {
    Session::stored_position(&m.backend(), &m.addr(), &deployment_key())
        .await
        .unwrap()
        .expect("the session has a stored position")
}

/// All seven reads agree with `Module::fresh` on a running chat, a closed chat, and a chat
/// reopened after a crash whose unfinished run is recovered by the first typed read.
#[tokio::test]
async fn seven_status_reads_match_fresh_views_across_states() {
    let reader_principal = Some(BindPrincipal::Reserved {
        module_id: "principal-reader".into(),
    });
    let m = module(vec![
        text_step("a1", "first answer"),
        text_step("b1", "second answer"),
    ])
    .await;

    // Phase 1: a running chat, with r1 finished and r2 in flight at its first model step.
    active(
        m.send_keyed("r1", "first", SendKey::SendId("k1".into()))
            .await,
    );
    m.in_step("r1", 1).await;
    m.gate.notify_one();
    m.ended("r1", "completed").await;
    active(
        m.send_keyed("r2", "second", SendKey::SendId("k2".into()))
            .await,
    );
    m.in_step("r2", 1).await;

    let r1_ids = StatusIds::for_run("r1", "k1", None);
    let r2_ids = StatusIds::for_run("r2", "k2", reader_principal.clone());
    let missing_ids = StatusIds {
        run_id: run_id("absent"),
        send_id: "send-absent".into(),
        assigned: Some(run_id("absent")),
        principal: None,
    };

    compare_seven_with_fresh(&m, &r1_ids, "running chat, finished r1").await;
    compare_seven_with_fresh(&m, &r2_ids, "running chat, active r2").await;
    compare_seven_with_fresh(&m, &missing_ids, "running chat, unknown ids").await;
    assert_eq!(
        m.registry.slot_state(&m.key),
        Some("open"),
        "the chat stayed open while it ran"
    );

    // Phase 2: a closed chat with no store actor holding it.
    m.gate.notify_one();
    m.ended("r2", "completed").await;
    m.close().await;
    assert_eq!(m.registry.slot_state(&m.key), None, "the chat is closed");
    compare_seven_with_fresh(&m, &r1_ids, "closed chat, r1").await;
    compare_seven_with_fresh(&m, &r2_ids, "closed chat, r2").await;
    compare_seven_with_fresh(&m, &missing_ids, "closed chat, unknown ids").await;
    assert_eq!(
        m.registry.slot_state(&m.key),
        None,
        "reads of a closed chat that needs no recovery keep the actor closed"
    );

    // Phase 3: leave an unfinished run as a crash leaves it, then let the typed read trigger
    // recovery before loading the fresh oracle view.
    let mut writer = m.writer().await;
    let mut start = writer
        .operations
        .run
        .as_ref()
        .unwrap()
        .start
        .clone()
        .unwrap();
    start.run_id = "crashed".into();
    start.submission_id = None;
    start.send_id = None;
    writer
        .append(&[Record::RunStart(Box::new(start))], true)
        .await
        .unwrap();
    writer.close().await.unwrap();

    let before = stored_position(&m).await;
    assert_eq!(
        m.registry.slot_state(&m.key),
        None,
        "no actor holds the session before the crash read"
    );
    let runtime = m.runtime();
    let first_typed = runtime
        .read(&m.registry, &m.key, query::RunStatus(run_id("crashed")))
        .await
        .expect("the first typed read is served")
        .expect("the crashed session exists");
    let after = stored_position(&m).await;
    assert_ne!(
        before, after,
        "the typed read recovered the crashed session first"
    );
    assert!(
        m.registry.slot_state(&m.key).is_some(),
        "recovery reopened the chat"
    );
    let fresh_after = m
        .fresh(&StoreReadRequest::RunStatus(run_id("crashed")))
        .await;
    assert_eq!(
        shape(StoreReadReply::RunStatus(first_typed)),
        shape(fresh_after),
        "reopened after crash: run.status of the first typed read"
    );

    let crashed_ids = StatusIds {
        run_id: run_id("crashed"),
        send_id: "send-crashed".into(),
        assigned: Some(run_id("crashed")),
        principal: None,
    };
    compare_seven_with_fresh(&m, &crashed_ids, "reopened after crash, crashed run").await;
    compare_seven_with_fresh(&m, &r1_ids, "reopened after crash, earlier r1").await;

    m.registry.stop_and_seal().await;
}

/// `read_checked` keeps outer refusals outside and puts inner payloads inside `Q::Answer`, and
/// `read` flattens it; `read_own` returns `HeldCalls`' associated answer on its no-expiry path.
#[tokio::test]
async fn read_checked_and_read_own_keep_their_typed_layers() {
    let empty = module(Vec::new()).await;
    let empty_runtime = empty.runtime();
    let missing = run_id("never-committed");
    let checked: crate::store_open::CheckedRead<
        Result<Option<broca_wire::RunAdmissionResponse>, ServeError>,
    > = empty_runtime
        .read_checked(
            &empty.registry,
            &empty.key,
            query::RunAdmission(missing.clone()),
        )
        .await;
    assert!(
        matches!(checked, Ok(None)),
        "missing session is Ok(None), got {checked:?}"
    );
    assert!(matches!(
        empty_runtime
            .read(&empty.registry, &empty.key, query::RunAdmission(missing))
            .await,
        Ok(None)
    ));
    empty.registry.stop_and_seal().await;

    let m = module(vec![text_step("a1", "one")]).await;
    active(
        m.send_keyed("r1", "first", SendKey::SendId("k1".into()))
            .await,
    );
    m.in_step("r1", 1).await;
    m.gate.notify_one();
    m.ended("r1", "completed").await;
    m.close().await;

    let runtime = m.runtime();
    let absent = run_id("no-such-run");
    match runtime
        .read_checked(&m.registry, &m.key, query::RunResult(absent.clone()))
        .await
    {
        Ok(Some(Ok(Err(ServeError::UnknownRun(id))))) => assert_eq!(id, "no-such-run"),
        other => panic!("inner RunResult error stays inside Q::Answer, got {other:?}"),
    }
    match runtime
        .read(&m.registry, &m.key, query::RunResult(absent.clone()))
        .await
    {
        Ok(Some(Err(ServeError::UnknownRun(id)))) => assert_eq!(id, "no-such-run"),
        other => panic!("read must preserve the inner RunResult error, got {other:?}"),
    }
    assert!(matches!(
        runtime
            .read_checked(&m.registry, &m.key, query::RunAdmission(absent))
            .await,
        Ok(Some(Ok(Ok(None))))
    ));

    let own: Result<Option<<query::HeldCalls as Query>::Answer>, ServeError> = runtime
        .read_own(
            Some(&m.registry),
            &m.key,
            query::HeldCalls {
                call_keys: vec!["call-key".into()],
            },
        )
        .await;
    assert!(
        matches!(own, Ok(Some(Ok(_)))),
        "held calls read as stored, got {own:?}"
    );
    m.registry.stop_and_seal().await;
}
