use super::super::super::{ended_link as access, BindObservation, ServeHandler};
use super::*;
use broca_records::record::{OpaqueJson, PlanManifest};
use cortexkit_role_llm_runner::ops;
use subc_protocol::scope::ScopeStatus;
use tokio::sync::mpsc;
use tokio::time::Instant;

const COMPACTOR: &str = "fixture-compactor";

struct Descriptions {
    describer: Arc<broca_subc::ModuleScopeDescriber>,
    questions: mpsc::Receiver<Frame>,
}

impl Descriptions {
    fn attach(ingress: &mut Ingress) -> Self {
        let describer = Arc::new(broca_subc::ModuleScopeDescriber::new());
        let (writer, questions) = mpsc::channel(4);
        describer.attach(writer);
        ingress.routes.scope_describer = Some(describer.clone());
        Self {
            describer,
            questions,
        }
    }

    async fn bind(
        &mut self,
        ingress: &mut Ingress,
        corr: u64,
        input: Input,
        status: ScopeStatus,
        answer: &ScopeStamp,
        expected_questions: usize,
    ) -> BindCompletion {
        ingress.bind(corr, input).await;
        let mut count = 0;
        let completed = loop {
            tokio::select! {
                biased;
                question = self.questions.recv() => {
                    count += 1;
                    assert!(count <= expected_questions, "bind {corr} asked scope.describe unexpectedly");
                    let question = question.unwrap();
                    assert_eq!(serde_json::from_slice::<serde_json::Value>(&question.body).unwrap(), json!({
                        "op": "scope.describe", "owner": answer.owner, "ref": answer.scope_ref,
                    }));
                    let reply = Frame::build(
                        FrameType::Response, control_flags(), 0, 0, question.header.corr,
                        serde_json::to_vec(&json!({
                            "op": "scope.describe", "status":status,
                            "scope_epoch":answer.scope_epoch, "scope":answer,
                            "daemon_incarnation":"fixture-daemon",
                            "owner_synced":true, "owner_configured":true,
                        })).unwrap(),
                    ).unwrap();
                    assert!(self.describer.on_frame(&reply));
                }
                completed = ingress.joined() => break completed,
            }
        };
        assert_eq!(count, expected_questions, "bind {corr} describe count");
        completed
    }
}

fn ended_stamp() -> ScopeStamp {
    let mut stamp = stamp("incumbent");
    stamp.parent_state = Some(ParentState::Ended);
    stamp
}

fn unscoped(rig: &Rig) -> Input {
    Input {
        stamp: None,
        ..Input::owner(rig, stamp("incumbent"))
    }
}

async fn linked_chat(name: &str) -> Rig {
    let rig = Rig::new(name).await;
    rig.seed(Some(&stored_scope()), &[incumbent(true)], &[])
        .await;
    rig
}

#[tokio::test]
async fn ended_link_keeps_a_stamped_bind_on_the_ordinary_rule() {
    let rig = linked_chat("ended-link-stamped").await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());
    let mut service = Descriptions::attach(&mut ingress);
    let ended = ended_stamp();

    let completed = service
        .bind(
            &mut ingress,
            1,
            unscoped(&rig),
            ScopeStatus::Live,
            &ended,
            1,
        )
        .await;
    assert_eq!(completed.bind.ended_link, Some(access::Access::Owner));
    ingress.finish(completed).await;
    ingress.check_reply(1, Reply::Ack).await;

    // The stamped route presents the service's earlier live stamp while describe now says ended.
    let stamped = Input::owner(&rig, stamp("incumbent"));
    let completed = service
        .bind(&mut ingress, 2, stamped, ScopeStatus::Live, &ended, 0)
        .await;
    assert!(matches!(completed.bind.scope, SendScope::Stamped(_)));
    assert_eq!(completed.bind.ended_link, None);
    ingress.finish(completed).await;
    ingress.check_reply(2, Reply::Ack).await;
    assert_eq!(ingress.routes.by_channel[&7].2.ended_link, None);
}

#[tokio::test]
async fn ended_link_requires_a_live_child_even_if_an_ended_parent_stamp_is_present() {
    let rig = linked_chat("ended-link-child-status").await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());
    let mut service = Descriptions::attach(&mut ingress);
    let ended = ended_stamp();
    // Include the matching stamp even on a non-live reply, to isolate the status check.
    for (corr, status, expected) in [
        (1, ScopeStatus::Live, Some(access::Access::Owner)),
        (2, ScopeStatus::Ended, None),
        (3, ScopeStatus::NotLive, None),
    ] {
        let completed = service
            .bind(&mut ingress, corr, unscoped(&rig), status, &ended, 1)
            .await;
        assert_eq!(
            completed.bind.ended_link, expected,
            "child status {status:?}"
        );
        ingress.finish(completed).await;
        ingress.check_reply(corr, Reply::Ack).await;
    }
}

#[tokio::test]
async fn ended_link_rejects_an_older_child_epoch() {
    let rig = linked_chat("ended-link-child-epoch").await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());
    let mut service = Descriptions::attach(&mut ingress);
    let mut ended = ended_stamp();
    let stored_epoch = stored_scope().scope_epoch;
    for (corr, epoch, expected) in [
        (1, stored_epoch, Some(access::Access::Owner)),
        (2, stored_epoch - 1, None),
    ] {
        ended.scope_epoch = epoch;
        let completed = service
            .bind(
                &mut ingress,
                corr,
                unscoped(&rig),
                ScopeStatus::Live,
                &ended,
                1,
            )
            .await;
        assert_eq!(completed.bind.ended_link, expected, "child epoch {epoch}");
        ingress.finish(completed).await;
        ingress.check_reply(corr, Reply::Ack).await;
    }
}

#[tokio::test]
async fn ended_link_does_not_change_the_compaction_providers_grant() {
    let rig = Rig::new("ended-link-compaction").await;
    let mut store = rig.create().await;
    let runtime = rig.registry.store_runtime().unwrap();
    let mut parts = runtime
        .parts_for(StorageClass::Ordinary, store.head().cipher())
        .clone();
    let manifest = PlanManifest {
        plan: OpaqueJson::from_json_text(
            json!({
                "compaction_item": {"provider": COMPACTOR, "preset": "default"},
            })
            .to_string(),
        )
        .unwrap(),
        plan_identity: "fixture-plan".into(),
        composition_digest: "fixture-composition".into(),
        system_digest: "fixture-system".into(),
        join_version: 1,
        route_providers: Vec::new(),
        rich_ui: None,
        tools: Arc::default(),
        system_text: "Summarize the chat.".into(),
        role_versions: Default::default(),
        fetches: Vec::new(),
        declarations: Vec::new(),
    };
    let mut run = episode(Some(&stored_scope()));
    let Record::RunStart(start) = &mut run[0] else {
        unreachable!()
    };
    let rest =
        broca_session_loop::run::manifest_parts(&manifest, &mut parts, &mut start.setup).unwrap();
    start.run_choices = Some(json!({"manifest":rest}));
    start.compaction_plan_version =
        Some(broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION);
    start.context_limit = Some(200_000);
    let [start, end] = run;
    store
        .append(&[Record::BillingBinding(incumbent(true)), start, end], true)
        .await
        .unwrap();
    drop(store);

    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());
    let mut service = Descriptions::attach(&mut ingress);
    let ended = ended_stamp();
    let completed = service
        .bind(
            &mut ingress,
            1,
            unscoped(&rig),
            ScopeStatus::Live,
            &ended,
            1,
        )
        .await;
    assert_eq!(completed.bind.ended_link, Some(access::Access::Owner));
    ingress.finish(completed).await;
    ingress.check_reply(1, Reply::Ack).await;

    let compactor = Input {
        role: Some(("compaction-runner", "v1")),
        principal: Some(principal(COMPACTOR)),
        ..unscoped(&rig)
    };
    let completed = service
        .bind(&mut ingress, 2, compactor, ScopeStatus::Live, &ended, 0)
        .await;
    assert_eq!(completed.bind.ended_link, None);
    ingress.finish(completed).await;
    ingress.check_reply(2, Reply::Ack).await;
    let (_, key, bind) = &ingress.routes.by_channel[&7];
    let caller = super::super::super::caller_module(bind).map(str::to_owned);
    let params =
        serde_json::value::to_raw_value(&json!({"select":{"by":"after"},"detail":"full"})).unwrap();
    let page = rig
        .registry
        .route_compaction_v2(key, caller, "session.entries".into(), params)
        .await
        .unwrap();
    assert!(serde_json::from_str::<serde_json::Value>(page.get()).unwrap()["entries"].is_array());
}

#[tokio::test]
async fn ended_link_limits_only_fate_reads_while_recovery_is_held() {
    let owner = BindObservation {
        ended_link: Some(access::Access::Owner),
        ..BindObservation::default()
    };
    assert_eq!(access::read_deadline(&owner, ops::SESSION_RELEASE), None);
    assert_eq!(access::read_deadline(&owner, "send.status"), None);
    let second = Duration::from_secs(1);
    for method in [ops::RUN_RESULT, ops::SESSION_SEND_STATUS] {
        let opening = Arc::new(TestPause::default());
        let rig = Rig::with_pauses(method, Some(opening.clone()), None).await;
        let mut store = rig.create().await;
        let [mut start, _] = episode(Some(&stored_scope()));
        let Record::RunStart(run) = &mut start else {
            unreachable!()
        };
        run.send_id = Some("fixture-send".into());
        store
            .append(&[Record::BillingBinding(incumbent(true)), start], true)
            .await
            .unwrap();
        drop(store);

        tokio::time::pause();
        let started = Instant::now();
        let deadline = access::read_deadline(&owner, method);
        assert_eq!(deadline, Some(started + second), "{method}");
        tokio::time::resume();
        let read = access::read(deadline, async {
            match method {
                ops::RUN_RESULT => rig
                    .registry
                    .run_result(&rig.key, broca_protocol::RunId("fixture-run".into()))
                    .await
                    .map(drop),
                ops::SESSION_SEND_STATUS => rig
                    .registry
                    .send_status_with_opening_name(
                        &rig.key,
                        "fixture-send",
                        Some(&stored_scope().owner),
                        None,
                    )
                    .await
                    .map(drop),
                _ => unreachable!(),
            }
        });
        tokio::pin!(read);
        tokio::select! {
            result = &mut read => panic!("{method} answered before recovery was held: {result:?}"),
            () = guarded(opening.reached.notified()) => {}
        }
        // The opener cannot answer until after the read gives up. Move to its deadline without
        // waiting for the ordinary repair window.
        tokio::time::pause();
        tokio::time::advance(second).await;
        let result = tokio::time::timeout(Duration::from_millis(100), &mut read)
            .await
            .expect("the read did not return after its one-second recovery window");
        assert!(
            matches!(
                result,
                Err(ServeError::Open(
                    _,
                    Some(broca_protocol::ErrorClass::Transient)
                ))
            ),
            "{method}: {result:?}"
        );
        tokio::time::resume();
        opening.release.notify_one();
        rig.open().await;
    }
}
