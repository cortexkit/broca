use broca_protocol::{BindPrincipal, ModelHandle};
use broca_session_loop::queue::{self, Receipt};
use broca_session_store::synthetic::{Runs, Shape};

use super::*;
use crate::session_cmd::SendKey;
use crate::store_actor::tests::{idle, plan_manifest, untooled, Commands};

const PENDING: &str = "selected";
const SUBMISSION: &str = "sub-selected";

async fn receipt(serving: &Serving) -> Value {
    send_status_as(serving, PENDING, Some(BindPrincipal::Direct)).await
}

async fn serve(fixture: &Fixture, reopen: bool) -> Serving {
    let (executor, mut actor) = fixture
        .actor(vec![reloads(); 8], &["follower answer"], None, reopen)
        .await;
    let registry = crate::LineageRegistry::new(Arc::new(crate::opener::DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(fixture.root.join("leases"))),
        executor.clone(),
        Arc::new(crate::store_open::StoreSlot::awaiting_key(
            &fixture.root,
            None,
        )),
    )));
    registry.enable_selected_turns_for_test();
    actor.registry = Some(registry.handle());
    if !reopen {
        // Stage the admitted send before the vault has answered so the first refusal
        // and its clock are produced by the actor, not written by the fixture.
        let mut runs = Runs::new(&Shape::production(2), 0);
        let mut opening = runs.start("plan-run");
        let Record::RunStart(start) = &mut opening[0][0] else {
            panic!("the setup run begins with RunStart");
        };
        let manifest = plan_manifest(
            "selection",
            json!({"model":{"provider":"stub", "model":"m"}}),
        );
        let rest =
            broca_session_loop::run::manifest_parts(&manifest, &mut actor.parts, &mut start.setup)
                .unwrap();
        start.model = ModelHandle::new("stub", "m");
        start.run_choices = Some(json!({"manifest":rest}));
        for batch in opening.into_iter().chain(runs.finish("plan-run", 1)) {
            actor.session.append(&batch, true).await.unwrap();
        }
        let req = untooled("send the refused message again");
        let mut queued = queue::queued_send(
            SUBMISSION,
            Some("key-selected"),
            &req,
            &Receipt {
                principal: Some(BindPrincipal::Direct),
                sent_by: Some(BindPrincipal::Direct),
                ..Default::default()
            },
            queue::Queued {
                written_at_ms: Some(START - 1),
                ..Default::default()
            },
            None,
            &mut actor.parts,
        )
        .unwrap();
        queue::freeze_queued_tier(&mut queued, None).unwrap();
        queued.delivery = Some("selected_turn".into());
        queued.replaces_send_id = Some("original".into());
        actor
            .session
            .append(&[Record::QueuedSend(queued)], true)
            .await
            .unwrap();
    }
    let (tx, rx) = mpsc::unbounded_channel();
    Serving {
        executor,
        commands: Commands::over(tx, fixture.backend),
        served: tokio::spawn(actor.serve(rx)),
    }
}

#[tokio::test]
async fn selected_turn_vault_wait_ends_at_its_original_deadline_and_unblocks_the_queue() {
    for restart in [false, true] {
        let fixture = Fixture::new("selected-turn-deadline");
        let serving = serve(&fixture, false).await;
        serving.until_asked(1).await;
        let status = receipt(&serving).await;
        assert_eq!(status["state"], "pending");
        assert_eq!(status["send_awaits"], awaits(START));
        assert_eq!(serving.asked(), [(PENDING.into(), START)]);
        assert_eq!(serving.executor.model_calls(), 0);
        let follower = send_with(
            &serving.commands,
            "follower",
            untooled("waiting next"),
            SendKey::SendId("key-follower".into()),
        )
        .await;
        is_pending(&follower, "follower");

        let serving = if restart {
            drop(serving.close().await);
            let midway = START + 2 * MINUTE;
            fixture.time(midway);
            let serving = serve(&fixture, true).await;
            serving.until_asked(1).await;
            let status = receipt(&serving).await;
            assert_eq!(status["state"], "pending");
            assert_eq!(status["send_awaits"], awaits(START));
            assert_eq!(serving.executor.model_calls(), 0);
            assert_eq!(serving.asked(), [(PENDING.into(), midway)]);
            serving
        } else {
            serving
        };

        fixture.time(DEADLINE - 1);
        broca_test_support::wait_until("the vault is asked just before the deadline", || async {
            let asked = serving.asked();
            if asked
                .iter()
                .any(|(run, at)| run == PENDING && *at == DEADLINE - 1)
            {
                Ok(())
            } else {
                Err(format!("{asked:?}"))
            }
        })
        .await;
        idle(&serving.commands).await;
        let status = receipt(&serving).await;
        assert_eq!(status["state"], "pending");
        assert_eq!(status["send_awaits"], awaits(START));
        assert_eq!(serving.executor.model_calls(), 0);

        // The next admission can reach a model, but it must be for the follower,
        // not the expired replacement.
        let before = serving.asked();
        assert!(before.iter().all(|(run, _)| run == PENDING));
        serving.executor.refuse(vec![None]);
        fixture.time(DEADLINE);
        until_ended(&fixture, 1).await;
        serving.until_asked(before.len() + 1).await;
        assert_eq!(
            &serving.asked()[before.len()..],
            &[("follower".into(), DEADLINE)]
        );
        assert_eq!(receipt(&serving).await, not_delivered(PENDING));
        assert_eq!(serving.executor.model_calls(), 1);
        let session = serving.close().await;
        let (started, _) = started_and_ended(&session).await;
        assert_eq!(started, ["plan-run", "follower"]);
        let records = stored(&fixture).await;
        assert_eq!(waits(&records), [(START, true, START)]);
        assert_eq!(ends(&records), [(SUBMISSION.to_owned(), DEADLINE)]);
        session.close().await.unwrap();
        broca_test_support::remove_rig_dir(&fixture.root);
    }
}
