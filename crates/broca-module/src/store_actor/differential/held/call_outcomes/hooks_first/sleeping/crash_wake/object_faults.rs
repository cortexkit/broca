use super::*;
use crate::store_actor::differential::held::call_outcomes::one_barrier::{step_count, Direct};
use crate::store_actor::differential::held::intake::reply_with_pictures;
use crate::store_actor::tests::{bind, deployment, idle, triple, ADDR};

#[tokio::test]
async fn crash_wake_object_write_failure_refuses_the_offer() {
    save_at_cut(0, 0).await;
}

#[tokio::test]
async fn crash_wake_object_sync_failure_refuses_the_offer() {
    save_at_cut(1, 1).await;
}

async fn save_at_cut(mutations_before_failure: usize, written_objects: usize) {
    let mut rig = Direct::run(
        Script::new(&[("held", Answer::Held)], &[]),
        &[("held", "read")],
        step_count(9),
        None,
    )
    .await;
    idle(&rig.commands).await;
    let mut session = rig.stops().await;
    Writer::append(&mut session, &[synthetic_session_hold(true)], true)
        .await
        .unwrap();
    // Record that older programs cannot open a chat with saved answers, and then reopen the
    // writer. Those steps write to storage too. Arm the fault only after both are done, so the
    // first write is to the object and the second operation syncs the object's directory.
    session.require_saved_held_result().await.unwrap();
    session.close().await.unwrap();
    let open = || async {
        let session = Session::load(
            rig.backend,
            SessionAddr(ADDR.into()),
            &triple(),
            &deployment(),
        )
        .await
        .unwrap();
        StoreActor::new(
            bind(),
            session,
            rig.executor.clone(),
            Box::new(rig.parts.clone()),
        )
    };
    let id = ToolCallId("held".into());
    let key = rig.script().sent_key("held");
    let offer = |event_id: &str, body: Value| HeldIntake {
        slots: rig.executor.slots.clone(),
        registration: LateResultRegistration {
            lineage: key.rsplit_once(':').unwrap().0.into(),
            call_key: key.clone(),
            module: "tools".into(),
            bind: bind(),
            scope: None,
            routed: false,
        },
        tool_call_id: id.clone(),
        event_id: event_id.into(),
        result: Some(reply_with_pictures(&id, &body)),
    };
    let objects = || {
        rig.backend
            .object_names(&SessionAddr(ADDR.into()))
            .into_iter()
            .filter(|name| name.contains("-media-"))
            .collect::<Vec<_>>()
    };

    let mut actor = open().await;
    assert!(actor.waiting_on_hold());
    let before = actor.session.next_seq();
    assert!(objects().is_empty());
    rig.backend.fail_once(mutations_before_failure);
    let result = actor
        .accept_held_result(offer("event-1", picture(FIRST, IMAGE)), None)
        .await;
    assert!(matches!(result, Err(error) if error.contains("failed once")));
    assert_eq!(
        actor.session.next_seq(),
        before,
        "no saved record was appended"
    );
    assert_eq!(objects().len(), written_objects);
    assert!(!actor.session.poisoned());
    drop(actor);

    let mut reopened = open().await;
    assert!(reopened.waiting_on_hold());
    let first = offer("event-1", picture(FIRST, IMAGE));
    assert!(matches!(
        reopened.accept_held_result(first, None).await,
        Ok(HeldIntakeDecision::Saved)
    ));
    let after_save = reopened.session.next_seq();
    let mut after_objects = objects();
    after_objects.sort_unstable();
    let competing = offer("event-2", picture(COMPETING, OTHER_IMAGE));
    assert!(matches!(
        reopened.accept_held_result(competing, None).await,
        Ok(HeldIntakeDecision::NoOp("another_event_was_saved"))
    ));
    assert_eq!(reopened.session.next_seq(), after_save);
    let mut final_objects = objects();
    final_objects.sort_unstable();
    assert_eq!(final_objects, after_objects);
    let run = reopened.unfinished_run().unwrap();
    let saved = run.open_batch.as_ref().unwrap().calls[0]
        .saved_held_result
        .as_ref()
        .unwrap();
    assert_eq!(saved.event_id, "event-1");
    assert!(saved.result.output.model_text().contains(FIRST));
    assert_eq!(saved.media.len(), 1);
    let ToolOutput::Parts { parts } = &saved.result.output else {
        panic!("the saved answer must contain the captured picture");
    };
    assert!(
        matches!(&parts[saved.media[0].part as usize], ToolOutputPart::Media { media }
        if media.sha256 == claimed_picture(IMAGE).sha256)
    );
    assert_eq!(rig.script().dispatched.lock().unwrap().len(), 1);
    assert_eq!(rig.executor.provider.inner.calls().len(), 1);
    reopened.session.close().await.unwrap();
}
