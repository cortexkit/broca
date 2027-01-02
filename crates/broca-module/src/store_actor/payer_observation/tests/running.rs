use broca_protocol::{PauseReason, RunId, SubmissionId};
use broca_session_loop::shared::{ActorWriter, PayerRefusal};
use broca_session_loop::spend_limit::PayerObservationSource;
use broca_session_loop::writer::Writer;
use broca_session_store::record::{Event, Pause};

use super::*;
use crate::store_actor::ActiveRun;

pub(super) fn attach<B: SessionBackend + Send + Sync + 'static>(
    actor: &mut StoreActor<B>,
) -> ActorWriter {
    let (writer, link) = ActorWriter::new(&actor.session, None);
    actor.run = Some(ActiveRun {
        folder_permit: None,
        terminal_retry: None,
        restart_from_seq: None,
        cancelling_pause: None,
        resume_pending: false,
        run_id: RunId(RUN.into()),
        one_shot: false,
        account_limit_resume: false,
        account_attempt: None,
        preserve_auth_pause: false,
        link,
        writer_gone: false,
        cancel: Default::default(),
        admitting: None,
        deferred_spending: None,
        list_wait: None,
        started: true,
        history_reconcile: None,
        submission: None,
        start_by: None,
        selected_start: None,
        done: tokio::spawn(std::future::pending()),
        step: Default::default(),
        tool_media: Arc::default(),
        warming: None,
        window: Default::default(),
        steer_yields: tokio::sync::watch::channel(Default::default()).0,
        seal: Default::default(),
    });
    writer
}

pub(super) async fn unfinished() -> StoreActor<&'static MemoryBackend> {
    let store: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = create(store, &fixtures::deployment()).await;
    session
        .append(
            &[Record::BillingBinding(incumbent()), run_start(false)],
            true,
        )
        .await
        .unwrap();
    actor(session)
}

struct SamePayer;

impl PayerObservationSource for SamePayer {
    async fn observe(&self, frozen: &SessionScope, deadline: Instant) -> PayerObservation {
        PayerObservation::from_service(
            frozen.clone(),
            deadline,
            live(frozen.scope_epoch, "a", true),
        )
    }
}

async fn serve_request<B: SessionBackend + Send + Sync + 'static>(actor: &mut StoreActor<B>) {
    let request = actor.run.as_mut().unwrap().link.next().await.unwrap();
    actor.serve_request(request).await;
}

#[tokio::test]
async fn a_running_claim_is_revoked_only_by_a_synced_lock_and_the_run_folds_it_in_order() {
    for changed in [false, true] {
        let mut actor = unfinished().await;
        let executor = Arc::new(fixtures::executor(Vec::new(), None));
        actor.executor = executor.clone();
        let mut client = attach(&mut actor);
        let (armed, ()) =
            guarded(async { tokio::join!(client.arm_payer_lane(), serve_request(&mut actor)) })
                .await;
        armed.unwrap();
        let handle = client
            .payer_handle(fixtures::triple(), scope(), RUN.into())
            .unwrap();
        let deadline = Instant::now() + WINDOW;
        let (claim, ()) = guarded(async {
            tokio::join!(
                handle.prepare(&SamePayer, deadline),
                serve_request(&mut actor)
            )
        })
        .await;
        let claim = claim.unwrap();
        // The run has not yet incorporated this actor-side record when the observation is appended.
        let earlier = actor.session.next_seq();
        actor
            .append_own(Record::Event(Event {
                name: "earlier".into(),
                run_id: None,
                body: None,
            }))
            .await
            .unwrap();
        let input = request(&actor, if changed { "b" } else { "a" }, true);
        let expected = if changed {
            OwnerPayerReply::Locked
        } else {
            OwnerPayerReply::Matched
        };
        assert_eq!(dispatch(&mut actor, input).await, expected);
        assert!(Instant::now() < deadline);
        assert_eq!(actor.run.as_ref().unwrap().run_id.0, RUN);
        assert!(executor.provider.inner.calls().is_empty());
        assert_eq!(actor.session.next_seq(), earlier + 1 + u64::from(changed));
        if changed {
            assert_eq!(claim.claim(), Err(PayerRefusal::LocalFailure));
        } else {
            assert!(claim.claim().is_ok());
        }
        let (caught_up, ()) =
            guarded(async { tokio::join!(client.caught_up(), serve_request(&mut actor)) }).await;
        caught_up.unwrap();
        assert_eq!(client.next_seq(), actor.session.next_seq());
        assert_eq!(
            client.operations().owner.billing_binding(),
            actor.session.operations.owner.billing_binding()
        );
        actor.run.take().unwrap().done.abort();
    }
}

#[tokio::test]
async fn a_lock_does_not_resume_a_paused_run() {
    if !crate::billing_owner::switch_tests::both_billing_modes_in_children(concat!(
        module_path!(),
        "::a_lock_does_not_resume_a_paused_run"
    )) {
        return;
    }
    let mut actor = unfinished().await;
    let executor = Arc::new(fixtures::executor(Vec::new(), None));
    actor.executor = executor.clone();
    actor
        .session
        .append(
            &[Record::Pause(Pause {
                run_id: RUN.into(),
                reason: PauseReason::ToolHeld,
                ts_ms: Some(2),
                error: None,
                account_limit: None,
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
            })],
            true,
        )
        .await
        .unwrap();
    let before = actor.session.next_seq();
    let input = request(&actor, "b", true);
    let (handle, commands) = mailbox(1);
    let answer = try_submit(&handle.tx, input).unwrap();
    drop(handle);
    let session = guarded(actor.serve_with_idle(commands, None)).await;
    assert_eq!(answer.await.unwrap(), OwnerPayerReply::Locked);
    assert!(executor.provider.inner.calls().is_empty());
    let records = session.records_from(before).await.unwrap();
    let run = session.operations.run.as_ref().unwrap();
    assert!(matches!(&records[0].1, Record::BillingBinding(binding) if binding.changed()));
    if crate::billing_owner::bills_linked_chats() {
        assert!(matches!(&records[1..], [(_, Record::RunEnd(end))]
            if end.run_id == RUN && end.reason == broca_protocol::RunFinishReason::Error
                && end.error.as_ref().is_some_and(|error| error.parse()["provider_code"] == "billing_owner_changed")));
    } else {
        assert_eq!(records.len(), 1);
        assert_eq!(run.paused, Some(PauseReason::ToolHeld));
        assert_eq!(run.finished, None);
    }
}

#[tokio::test]
async fn an_observation_waits_for_the_start_of_a_due_send() {
    let mut actor = unfinished().await;
    let _writer = attach(&mut actor);
    let active = actor.run.as_mut().unwrap();
    assert!(active.started);
    active.started = false;
    active.submission = Some(SubmissionId("fixture-submission".into()));
    active.list_wait = Some(crate::SendListWait::for_due_turn());
    let (handle, mut commands) = mailbox(1);
    let _answer = try_submit(&handle.tx, request(&actor, "b", true)).unwrap();
    let command = commands.try_recv().unwrap();
    assert!(actor.waits_for_due_start(&command));
    commands.deferred.push_back(command);
    assert!(!actor.serves_commands(&commands));
    actor.run.as_mut().unwrap().started = true;
    assert!(actor.serves_commands(&commands));
    actor.run.take().unwrap().done.abort();
}
