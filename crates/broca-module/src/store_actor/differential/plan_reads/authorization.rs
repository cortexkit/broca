use super::*;
use crate::reader_admission::{admit, ReadAccess};
use crate::store_reads::{query, StoreReadReply, StoreReadRequest};
use broca_records::record::OpaqueJson;
use broca_session_store::record::{QueuedSend, Retraction};
use serde_json::{json, Value};

mod cutoff;

fn principal(module: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module.into(),
    }
}

fn read(principal: Option<BindPrincipal>) -> ReadAccess {
    ReadAccess {
        principal,
        op: "session.read".into(),
        send: None,
        run: None,
    }
}

fn send_status(module: &str, id: &str) -> ReadAccess {
    ReadAccess {
        principal: Some(principal(module)),
        op: "send.status".into(),
        send: Some((Some(RunId(id.into())), id.into())),
        run: None,
    }
}

fn run_result(module: &str, run: &str) -> ReadAccess {
    ReadAccess {
        principal: Some(principal(module)),
        op: "run.result".into(),
        send: None,
        run: Some(RunId(run.into())),
    }
}

fn policy(label: &str, reader: &str, senders: Value) -> PlanManifest {
    let mut manifest = super::super::super::plan_view_tests::manifest(label, false);
    let mut plan: Value = serde_json::from_str(manifest.plan.as_json_text()).unwrap();
    plan["readers"] = json!([reader]);
    plan["senders"] = senders;
    manifest.plan = OpaqueJson::from_json_text(plan.to_string()).unwrap();
    manifest
}

async fn served(m: &Module, request: StoreReadRequest) -> StoreReadReply {
    runtime(m)
        .read_raw(&m.registry, &m.key, request)
        .await
        .unwrap()
        .unwrap()
}

async fn reads_match(m: &Module, cases: &[(ReadAccess, bool)], using_full_view: bool) {
    let counts = view_counts(m);
    let view = full_view(m).await;
    let store = runtime(m);
    let parts = store.parts_for(CLASS, view.head().cipher());
    for (access, allowed) in cases {
        let expected = admit(&view, parts, access, 0).await;
        assert_eq!(expected.is_ok(), *allowed, "{access:?}: {expected:?}");
        for _ in 0..2 {
            let actual = runtime(m)
                .read(
                    &m.registry,
                    &m.key,
                    query::AuthorizationRead(access.clone()),
                )
                .await
                .expect("expected a read decision")
                .unwrap();
            assert_eq!(
                format!("{actual:?}").as_bytes(),
                format!("{expected:?}").as_bytes(),
                "{access:?}"
            );
        }
    }
    if !using_full_view {
        assert_eq!(
            view_counts(m),
            counts,
            "authorization used the whole view cache"
        );
    }
}

async fn ownership_matches(
    m: &Module,
    using_full_view: bool,
) -> Result<broca_core::SessionOwnershipV1, String> {
    let counts = view_counts(m);
    let view = full_view(m).await;
    let expected = broca_session_loop::owner::ownership_with_plan(
        &view.operations,
        runtime(m).parts_for(CLASS, view.head().cipher()),
    )
    .map_err(|error| format!("the session's stored owner can't be read: {error}"));
    for _ in 0..2 {
        let actual = runtime(m)
            .read(&m.registry, &m.key, query::AuthorizationOwnership)
            .await
            .expect("expected full ownership")
            .unwrap();
        assert_eq!(
            serde_json::to_vec(&actual).unwrap(),
            serde_json::to_vec(&expected).unwrap()
        );
        assert_eq!(actual, expected, "the first frozen plan is not serialized");
    }
    if !using_full_view {
        assert_eq!(
            view_counts(m),
            counts,
            "ownership used the whole view cache"
        );
    }
    expected
}

fn receipt(id: &str, module: &str) -> [Record; 2] {
    let submission_id = format!("sub-{id}");
    [
        Record::QueuedSend(QueuedSend {
            wait_for_account: None,
            replaces_send_id: None,
            refuse_spend_limit: None,
            submission_id: submission_id.clone(),
            send_id: Some(id.into()),
            input: Vec::new(),
            setup: Vec::new(),
            ts_ms: None,
            written_at_ms: None,
            request: None,
            receipt: Some(json!({"principal": principal(module)}).into()),
            delivery: None,
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
            media: Vec::new(),
        }),
        Record::Retraction(Retraction {
            submission_id,
            failure: None,
            ended: None,
        }),
    ]
}

#[tokio::test]
async fn closed_authorization_matches_full_view_across_reader_and_sender_refresh() {
    use super::super::super::tests::text_step;

    let m = both_in(
        vec![text_step("a1", "one"), text_step("a2", "two")],
        Cipher::None,
    )
    .await;
    let initial = policy(
        "first",
        "reader-one",
        json!([
            {"module":"sender", "interrupt":true}, {"module":"successor", "succeeds":"sender"}
        ]),
    );
    send(&m, "r1", "claude-sonnet-4-5", Some(initial), true).await;
    let mut writer = m.load().await;
    writer
        .append(&receipt("sent", "sender"), true)
        .await
        .unwrap();
    writer
        .append(&receipt("ungranted", "without-grant"), true)
        .await
        .unwrap();
    writer.close().await.unwrap();
    let first = ownership_matches(&m, false).await.unwrap();
    let cases = [
        (read(Some(principal("prefrontal"))), true),
        (read(Some(principal("reader-one"))), true),
        (read(Some(principal("reader-two"))), false),
        (read(Some(principal("stranger"))), false),
        (read(Some(BindPrincipal::Direct)), true),
        (read(None), false),
        (send_status("sender", "sent"), true),
        (send_status("successor", "sent"), true),
        (send_status("without-grant", "ungranted"), false),
        (send_status("sender", "ungranted"), false),
        (send_status("stranger", "sent"), false),
        (
            ReadAccess {
                principal: Some(BindPrincipal::Direct),
                ..send_status("sender", "sent")
            },
            false,
        ),
        (run_result("prefrontal", "r1"), true),
        (run_result("sender", "r1"), false),
        // The sender's message never opened a run.
        (run_result("sender", "sent"), false),
        (run_result("sender", "no-such-run"), false),
        (run_result("stranger", "r1"), false),
    ];
    reads_match(&m, &cases, false).await;
    let next = policy(
        "second",
        "reader-two",
        json!([
            {"module":"next-sender", "interrupt":true}
        ]),
    );
    refresh(&m, 1, next).await;
    let refreshed = ownership_matches(&m, false).await.unwrap();
    assert_eq!(refreshed.first_episode, first.first_episode);
    assert_eq!(refreshed.effective_senders()[0].module, "next-sender");
    let mut cases = cases;
    cases[1].1 = false;
    cases[2].1 = true;
    cases[6].1 = false;
    cases[7].1 = false;
    reads_match(&m, &cases, false).await;
    send(&m, "r2", "claude-sonnet-4-5", None, true).await;
    reads_match(&m, &cases, false).await;
}

#[tokio::test]
async fn closed_authorization_matches_legacy_and_import_ownership() {
    use super::super::super::tests::text_step;
    use broca_protocol::{ContentBlock, Message, Role};
    use broca_session_store::record::ImportReceipt;

    let m = module(vec![text_step("a1", "one")]).await;
    send(&m, "legacy", "claude-sonnet-4-5", None, false).await;
    let owner = ownership_matches(&m, false).await.unwrap();
    assert!(owner.first_episode.unwrap().plan.is_none());
    reads_match(
        &m,
        &[
            (read(Some(principal("prefrontal"))), true),
            (read(Some(principal("stranger"))), true),
            (read(Some(principal("basal"))), false),
            (read(Some(BindPrincipal::Direct)), true),
        ],
        false,
    )
    .await;

    let mut m = module(Vec::new()).await;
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
    let inline = ownership_matches(&m, false).await.unwrap();
    assert_eq!(inline.first_episode.unwrap().run_id.0, "import");
    let view = full_view(&m).await;
    let mut records: Vec<_> = view
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .skip_while(|record| !matches!(record, Record::RunStart(_)))
        .collect();
    drop(view);
    let Record::RunStart(seed) = &mut records[0] else {
        panic!("expected the import seed")
    };
    seed.seeded = Some(true);
    m.key.session = "file-import".into();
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
    // A file import adds an ID map to the seeded start. Until a real run admits the
    // imported chat, that start records ownership but is not its first admission.
    writer
        .append_import(
            &records,
            Vec::new(),
            vec![("source-message".into(), 1)],
            &ImportReceipt {
                import_id: "file-import".into(),
                digest: "fixture".into(),
                shape: "runner".into(),
                moves: Vec::new(),
                imported_messages: 1,
                dropped_system_messages: 0,
                sealed_move: None,
                move_id: None,
            },
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    let file = ownership_matches(&m, false).await.unwrap();
    assert!(file.first_episode.is_none());
    assert_eq!(file.first_principal, inline.first_principal);
    let cases = [
        read(None),
        read(Some(principal("stranger"))),
        read(Some(BindPrincipal::Direct)),
    ];
    let view = full_view(&m).await;
    let store = runtime(&m);
    let parts = store.parts_for(CLASS, view.head().cipher());
    let mut expected = Vec::new();
    for access in cases {
        let allowed = admit(&view, parts, &access, 0).await.is_ok();
        expected.push((access, allowed));
    }
    drop(view);
    reads_match(&m, &expected, false).await;
}

#[tokio::test]
async fn closed_authorization_does_not_grant_from_an_unreadable_setup_part() {
    use super::super::super::tests::text_step;
    use broca_session_store::codec::Digest;
    use broca_session_store::record::PartKind;

    let mut m = both_in(vec![text_step("a1", "one")], Cipher::None).await;
    let plan = policy("first", "reader", json!([]));
    send(&m, "r1", "claude-sonnet-4-5", Some(plan), true).await;
    let view = full_view(&m).await;
    let mut start = view.operations.owner.first_start.clone().unwrap();
    let end = view
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| {
            if let Record::RunEnd(end) = record {
                Some(end)
            } else {
                None
            }
        })
        .unwrap();
    start
        .setup
        .iter_mut()
        .find(|part| part.kind == PartKind::Plan)
        .unwrap()
        .digest = Digest([0x99; 32]);
    drop(view);
    m.key.session = "missing-setup".into();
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
            &[Record::RunStart(Box::new(start)), Record::RunEnd(end)],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    assert!(ownership_matches(&m, true)
        .await
        .unwrap_err()
        .contains("first run's start"));
    reads_match(
        &m,
        &[
            (read(Some(core())), false),
            (read(Some(principal("reader"))), false),
            (read(Some(BindPrincipal::Direct)), false),
        ],
        true,
    )
    .await;
}

#[tokio::test]
async fn closed_authorization_refuses_a_moved_session_even_with_kept_facts() {
    use super::super::super::tests::text_step;
    use broca_session_store::session::{moves, SessionError};

    let m = both_in(vec![text_step("a1", "one")], Cipher::None).await;
    let plan = policy("first", "reader", json!([]));
    send(&m, "r1", "claude-sonnet-4-5", Some(plan), true).await;
    let access = read(Some(principal("reader")));
    reads_match(&m, &[(access.clone(), true)], false).await;
    ownership_matches(&m, false).await.unwrap();
    let at = full_view(&m).await.position();
    let store = runtime(&m);
    let backend = store.backend(CLASS);
    let addr = addr(&m);
    moves::freeze(&backend, &addr, at.version, "cut", store.deployment())
        .await
        .unwrap();
    moves::release(
        &backend,
        &addr,
        "cut",
        "other-machine",
        Some("other-box"),
        store.deployment(),
    )
    .await
    .unwrap();
    let expected = match Session::view(backend, addr, &triple(&m.key), store.deployment()).await {
        Err(error @ SessionError::SessionMoved { .. }) => {
            ServeError::from(crate::store_open::view_error(&m.key, error))
        }
        _ => panic!("the full view must refuse the moved session"),
    };
    for request in [
        StoreReadRequest::AuthorizationRead(access),
        StoreReadRequest::AuthorizationOwnership,
    ] {
        match store.read_raw(&m.registry, &m.key, request).await {
            Err(error) => assert_eq!(
                format!("{error:?}").as_bytes(),
                format!("{expected:?}").as_bytes()
            ),
            _ => panic!("the moved session must refuse before answering"),
        }
    }
}

#[test]
#[ignore = "synthetic 40k-message allocation measurement"]
fn closed_authorization_40k_peak() {
    use super::super::super::tests::text_step;
    use broca_session_store::synthetic::{self, Shape};
    use broca_test_support::alloc::Group;
    use std::time::Duration;

    struct NoRuns;
    impl crate::executor::RunExecutor for NoRuns {}

    let group = Group::new();
    tokio::runtime::Builder::new_current_thread()
        .on_thread_start(group.joiner()).enable_all().build().unwrap().block_on(async {
            let m = both_in(vec![text_step("a1", "one")], Cipher::None).await;
            let plan = policy("first", "reader", json!([{"module":"sender"}]));
            send(&m, "initial", "claude-sonnet-4-5", Some(plan), true).await;
            let mut writer = m.load().await;
            let written = synthetic::write(&mut writer, &Shape::production(40_000)).await.unwrap();
            assert!(written.messages >= 40_000);
            writer.append(&receipt("sent", "sender"), true).await.unwrap();
            writer.close().await.unwrap();

            for request in [
                StoreReadRequest::AuthorizationRead(send_status("sender", "sent")),
                StoreReadRequest::AuthorizationOwnership,
            ] {
                let store = StoreRuntime::open(
                    &m.dir,
                    broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
                    Arc::new(NoRuns),
                    Duration::from_secs(60),
                ).await.unwrap();
                let full_runtime = runtime(&m);
                let measure = group.start();
                let view = full_view(&m).await;
                let parts = full_runtime.parts_for(CLASS, view.head().cipher());
                let expected = match &request {
                    StoreReadRequest::AuthorizationRead(access) => {
                        assert!(admit(&view, parts, access, 0).await.is_ok());
                        None
                    }
                    StoreReadRequest::AuthorizationOwnership => Some(
                        broca_session_loop::owner::ownership_with_plan(&view.operations, parts).unwrap()
                    ),
                    _ => unreachable!(),
                };
                let whole_view_peak = measure.read().peak;
                drop((measure, view));

                let mut peaks = Vec::new();
                for _ in 0..2 {
                    let measure = group.start();
                    let reply = store.read_raw(&m.registry, &m.key, request.clone()).await.unwrap();
                    peaks.push(measure.read().peak);
                    drop(measure);
                    match reply {
                        Some(StoreReadReply::AuthorizationOwnership(Ok(ownership))) => assert_eq!(Some(ownership), expected),
                        Some(StoreReadReply::AuthorizationRead(Ok(()))) => assert!(expected.is_none()),
                        _ => panic!("expected authorization to answer"),
                    }
                }
                assert_eq!(store.views().memory(|_| 0).loads, Some(0));
                println!(
                    "{} messages, {} synthetic records; {} peak requested heap: whole view {whole_view_peak} B, cold {} B, repeat {} B",
                    written.messages, written.records, request.name(), peaks[0], peaks[1]
                );
            }
        });
}
