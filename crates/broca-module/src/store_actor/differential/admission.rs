//! The first send's baseline, including retries and actor reopen, pinned.

use std::sync::Arc;

use broca_protocol::RunId;
use broca_session_store::keys::Cipher;

use super::super::tests::{request, text_step};
use super::head::both_with_cipher;
use super::Module;
use crate::actor::{SendKey, SendOutcome, SendPlan};
use crate::executor::RunKind;
use crate::serve::ServeHandler;

async fn send(
    module: &Module,
    run: &str,
    manifest: &Arc<broca_records::record::PlanManifest>,
) -> SendOutcome {
    send_with_key(module, run, SendKey::RunId, Some(manifest)).await
}

async fn send_with_key(
    module: &Module,
    run: &str,
    key: SendKey,
    manifest: Option<&Arc<broca_records::record::PlanManifest>>,
) -> SendOutcome {
    let mut request = request("hello");
    request.tools = None;
    module
        .registry
        .route_submission(
            &module.key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(run.into())),
                request: Box::new(module.caller.shape(run, &key, request)),
                kind: RunKind::FreshOrResume,
                key,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: manifest.map(|manifest| {
                    Box::new(SendPlan {
                        identity: manifest.plan_identity.clone(),
                        manifest: Some(Arc::clone(manifest)),
                        model_check: None,
                    })
                }),
                order: None,
            },
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn send_status_matches_the_whole_repeat_reply_for_open_waiting_and_closed_sends() {
    use broca_wire::SendReplyWire;
    use serde_json::{to_value, Value};

    async fn repeated(
        module: &Module,
        id: &str,
        manifest: Option<&Arc<broca_records::record::PlanManifest>>,
    ) -> Value {
        let run = RunId(id.into());
        let outcome = send_with_key(module, id, SendKey::SendId(id.into()), manifest).await;
        to_value(
            crate::serve::send_status_reply(outcome, &run, || {
                Ok(module
                    .registry
                    .admission_baseline(&module.key, &run, Some(id)))
            })
            .unwrap(),
        )
        .unwrap()
    }

    async fn status(module: &Module, id: &str) -> SendReplyWire {
        module
            .registry
            .send_status(&module.key, id, None)
            .await
            .unwrap()
    }

    let plan = Arc::new(super::refresh::first_plan());
    let mut replies = Vec::new();
    for (name, manifest) in [("planned", Some(&plan)), ("planless", None)] {
        let (module, gate) = both_with_cipher(
            vec![text_step("a1", "first"), text_step("a2", "second")],
            true,
            Cipher::None,
        )
        .await;
        module.registry.set_cache_declarer(Arc::new(DeclaredCache));
        assert!(matches!(
            send_with_key(&module, "first", SendKey::SendId("first".into()), manifest).await,
            SendOutcome::Active { .. }
        ));
        let active = to_value(status(&module, "first").await).unwrap();
        assert_eq!(active["state"], "active");
        let repeat = repeated(&module, "first", manifest).await;
        eprintln!("admitting status {name}: {active}");
        replies.push((name, active, repeat));

        assert!(matches!(
            send_with_key(&module, "waiting", SendKey::SendId("waiting".into()), None).await,
            SendOutcome::Pending { .. }
        ));
        let waiting = to_value(status(&module, "waiting").await).unwrap();
        assert_eq!(waiting["state"], "pending");
        assert_eq!(waiting, repeated(&module, "waiting", None).await);

        let gate = gate.unwrap();
        gate.notify_one();
        broca_test_support::wait_until("the queued run starts", || async {
            let reply = to_value(status(&module, "waiting").await).unwrap();
            (reply["state"] == "active")
                .then_some(())
                .ok_or_else(|| reply.to_string())
        })
        .await;
        gate.notify_one();
        module.closed().await;

        let closed = to_value(status(&module, "first").await).unwrap();
        assert_eq!(closed["state"], "finished");
        assert!(module.registry.slot_state(&module.key).is_none());
        replies.push((name, closed, repeated(&module, "first", manifest).await));
    }
    for (name, read, replay) in replies {
        assert_eq!(replay["baseline"]["cache"]["warm"], "supported");
        assert_eq!(read, replay, "{name} {} receipt", read["state"]);
    }
}

#[tokio::test]
async fn the_admitting_sends_baseline_and_retries_match_in_both_cipher_modes() {
    compare(false).await;
}

#[tokio::test]
async fn a_planned_admitting_send_carries_its_cache_declaration_in_both_cipher_modes() {
    compare(true).await;
}

struct DeclaredCache;

impl crate::cache::CacheDeclarer for DeclaredCache {
    fn declare(
        &self,
        _: &broca_records::record::RunConfig,
    ) -> Option<crate::cache::CacheDeclaration> {
        Some(crate::cache::CacheDeclaration {
            ttl_ms: Some(300_000),
            ttl_options_ms: vec![300_000, 3_600_000],
            read_refreshes_ttl: Some(true),
            warm: Ok(()),
            basis: Some("frozen-policy".into()),
            requested_ttl_ms: Some(300_000),
        })
    }
}

async fn compare(cache: bool) {
    for cipher in [Cipher::XChaCha20Poly1305, Cipher::None] {
        let steps = vec![text_step("a1", "first"), text_step("a2", "second")];
        let (store, store_gate) = both_with_cipher(steps, true, cipher).await;
        if cache {
            store.registry.set_cache_declarer(Arc::new(DeclaredCache));
        }
        let manifest = Arc::new(super::refresh::first_plan());
        let mut first = None;
        for run in ["r1", "r2"] {
            let mut baselines = Vec::new();
            for (module, gate) in [(&store, &store_gate)] {
                let sent = send(module, run, &manifest).await;
                assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
                let baseline =
                    module
                        .registry
                        .admission_baseline(&module.key, &RunId(run.into()), None);
                let retry = send(module, run, &manifest).await;
                assert!(matches!(retry, SendOutcome::Active { .. }), "{retry:?}");
                assert_eq!(
                    module
                        .registry
                        .admission_baseline(&module.key, &RunId(run.into()), None),
                    baseline
                );
                if run == "r2" {
                    assert_eq!(
                        module
                            .registry
                            .admission_baseline(&module.key, &RunId("r1".into()), None),
                        first
                    );
                }
                baselines.push(baseline);
                gate.as_ref().unwrap().notify_one();
                module.closed().await;
            }
            broca_test_support::pin!(format!("baseline of {run}"), baselines[0]);
            if run == "r1" {
                assert!(
                    baselines[0].is_some(),
                    "the admitting send carries a baseline"
                );
                assert_eq!(baselines[0].as_ref().unwrap().cache.is_some(), cache);
                first = baselines[0].clone();
            } else {
                assert!(baselines[0].is_none(), "a later send carries no baseline");
            }
        }
    }
}
