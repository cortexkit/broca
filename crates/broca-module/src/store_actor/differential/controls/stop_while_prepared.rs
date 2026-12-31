//! The module stops while a message that would start a run is still with the session's input hooks.

use super::super::{hello, module_over, IDLE};
use super::*;

/// An input hook that never answers.
#[derive(Default)]
struct Silent {
    asked: Notify,
}

#[async_trait]
impl HookPlane for Silent {
    async fn hook(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        self.asked.notify_one();
        std::future::pending().await
    }
}

/// The sender is told that the module is stopping, the refusal that says the same send may be
/// repeated after the restart.
#[tokio::test]
async fn a_message_still_with_its_hooks_is_refused_as_stopping() {
    let silent = Arc::new(Silent::default());
    let mut executor = store::executor(hello(), None);
    executor.planes.hooks = Some(silent.clone());
    let module = module_over(executor, None, None, IDLE).await;
    let plan = noting_plan("pass");
    let send = module.registry.route_submission(
        &module.key,
        crate::session_cmd::ActorSend {
            opening_agent_id: None,
            list_wait: Default::default(),
            session_class: None,
            retention: None,
            stop_sequences_named: false,
            conversation_key: None,
            title: None,
            run_id: Some(RunId("r1".into())),
            request: Box::new(
                module
                    .caller
                    .shape("r1", &SendKey::Minted, untooled("first")),
            ),
            kind: RunKind::FreshOrResume,
            key: SendKey::Minted,
            skip_materialization: false,
            delivery: Delivery::Queue,
            plan: Some(Box::new(SendPlan {
                identity: plan.plan_identity.clone(),
                manifest: Some(plan),
                model_check: None,
            })),
            order: None,
        },
    );
    let stop = async {
        silent.asked.notified().await;
        module.registry.stop_and_seal().await
    };
    let (answer, sealed) = tokio::join!(send, stop);
    assert!(sealed);
    let answer = answer.expect("the session opened");
    assert!(
        matches!(answer, SendOutcome::ModuleStopping(_)),
        "{answer:?}"
    );
}
