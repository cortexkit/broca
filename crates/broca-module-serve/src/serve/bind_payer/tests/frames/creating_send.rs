use std::sync::{
    atomic::{AtomicUsize, Ordering},
    OnceLock,
};

use broca_core::{OutputEvent, StubProvider, StubToolPlane};
use broca_module::executor::{StoreRunEnd, StoreRunJob};
use broca_protocol::spend_budget::{Verdict, VerdictRequest};
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};
use broca_session_loop::Writer;

use super::claims::store_exec;
use super::*;

#[derive(Default)]
struct Scope(OnceLock<Arc<broca_subc::ModuleScopeDescriber>>);

#[async_trait::async_trait]
impl BudgetOwner for Scope {
    async fn observe_payer(
        &self,
        scope: &SessionScope,
        deadline: Instant,
    ) -> Option<broca_core::payer_observation::PayerObservation> {
        let describer = self.0.get().expect("scope socket attached");
        Some(
            broca_subc::subc_plane::describe_payer(describer.as_ref(), scope, true, deadline).await,
        )
    }

    fn needs_check(&self, _: &broca_records::record::AuthSelection) -> bool {
        false
    }

    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        None
    }

    async fn verdict(
        &self,
        _: &LineageKey,
        _: Option<&SessionScope>,
        _: VerdictRequest,
        _: Question,
        _: Instant,
    ) -> BudgetReply {
        BudgetReply::answer(Verdict::allow())
    }

    async fn release(&self, _: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        panic!("a creating send with no spending reservation has no hold to release")
    }
}

struct Executor {
    scope: Arc<Scope>,
    started: AtomicUsize,
    linked: bool,
}

#[async_trait::async_trait]
impl RunExecutor for Executor {
    fn spend_budget(&self) -> Option<Arc<dyn BudgetOwner>> {
        Some(self.scope.clone())
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: tokio::sync::mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        assert_eq!(job.writer.operations().owner.episodes, 0);
        let binding = job.writer.operations().owner.billing_binding();
        if self.linked {
            assert_eq!(binding, Some(&incumbent(true)));
        } else {
            assert_eq!(binding, None);
        }
        self.started.fetch_add(1, Ordering::SeqCst);
        let provider = StubProvider::new(vec![vec![broca_protocol::NormalizedEvent::Control(
            broca_protocol::ProviderControl::Finished {
                usage: Default::default(),
                finish_reason: broca_protocol::FinishReason::Stop,
                retries_used: 0,
            },
        )]]);
        store_exec::run_on_store(job, &out, &provider, &StubToolPlane::new(), None).await
    }
}

#[tokio::test]
async fn billing_owner_creating_send_checks_the_service_before_opening_the_actor() {
    let enabled = cfg!(all(debug_assertions, feature = "test-hooks"))
        && std::env::var("BROCA_TEST_HOOKS_BILLING_OWNER_V1").as_deref() == Ok("1");
    use broca_session_store::keys::Cipher;
    for (name, billed, pending, left_header) in [
        ("ordinary", false, false, None),
        ("linked", true, false, None),
        ("pending", true, true, None),
        ("left-ordinary", false, false, Some(Cipher::None)),
        ("left-plain", true, false, Some(Cipher::None)),
        (
            "left-encrypted",
            true,
            false,
            Some(Cipher::XChaCha20Poly1305),
        ),
        ("left-pending-plain", true, true, Some(Cipher::None)),
        (
            "left-pending-encrypted",
            true,
            true,
            Some(Cipher::XChaCha20Poly1305),
        ),
    ] {
        let linked = enabled && billed;
        let executor = Arc::new(Executor {
            scope: Arc::default(),
            started: AtomicUsize::new(0),
            linked,
        });
        let name = format!("first-payer-{name}");
        let deployment =
            || Rig::deployment().creating(left_header.unwrap_or(Cipher::XChaCha20Poly1305));
        if left_header.is_some() {
            let before = Rig::with_deployment(&name, None, executor.clone(), deployment()).await;
            let header = before.create_with(&deployment()).await;
            assert!(header
                .open_log_records()
                .await
                .unwrap()
                .iter()
                .all(|(_, record)| matches!(record, Record::WriterOpened(_))));
            drop(header);
            drop(before);
        }
        let rig = Rig::with_deployment(&name, None, executor.clone(), deployment()).await;
        let before = rig.position().await;
        assert_eq!(before.is_some(), left_header.is_some());
        let mut peer = Peer::connect(&rig, long_window()).await;
        assert!(executor.scope.0.set(peer.describer.clone()).is_ok());
        let mut presented = stamp("incumbent");
        presented.billed_to_parent = billed;
        peer.bind(&rig, BIND, presented.clone()).await;
        acknowledged(&peer.recv().await, BIND);
        peer.send(frame(
            FrameType::Request,
            ROUTE,
            BIND as u32,
            60,
            serde_json::to_vec(&json!({"method": "session.send", "params": {
                "prompt": "synthetic first send", "send_id": "new-send",
                "model": {"provider": "fixture", "model": "model"}
            }}))
            .unwrap(),
        ))
        .await;
        let mut reply = peer.recv().await;
        if linked {
            expect_header(&reply, FrameType::Request, 0, 0, reply.header.corr);
            assert_eq!(body(&reply)["op"], "scope.describe");
            assert_eq!(body(&reply)["ref"], json!(presented.scope_ref));
            assert_eq!(body(&reply)["owner"], json!(presented.owner));
            assert_eq!(rig.position().await, before);
            if pending {
                presented.parent_state = Some(subc_protocol::scope::ParentState::Pending);
            }
            peer.send(frame(
                FrameType::Response,
                0,
                0,
                reply.header.corr,
                serde_json::to_vec(&json!({
                    "op": "scope.describe", "status": "live", "scope_epoch": presented.scope_epoch,
                    "daemon_incarnation": "fixture-daemon", "owner_synced": true,
                    "owner_configured": true, "scope": presented,
                }))
                .unwrap(),
            ))
            .await;
            reply = peer.recv().await;
        }
        if linked && pending {
            expect_header(&reply, FrameType::Error, ROUTE, BIND as u32, 60);
            assert_eq!(body(&reply)["detail"]["class"], "transient");
            assert_eq!(rig.position().await, before);
            assert_eq!(executor.started.load(Ordering::SeqCst), 0);
        } else {
            expect_header(&reply, FrameType::Response, ROUTE, BIND as u32, 60);
            assert_eq!(executor.started.load(Ordering::SeqCst), 1);
        }
        assert_eq!(peer.scope_lookups, usize::from(linked));
        peer.finish().await;
    }
}
