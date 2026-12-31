use super::*;

const KEY: &str = "lineage:4";

async fn scoped(name: &str, exact: bool, registered: u64) -> Rig {
    let bind = session(name);
    let scope = |epoch: u64| {
        json!({"owner": {"kind":"reserved", "module_id":"broca"},
                                    "ref":"ref", "scope_epoch":epoch})
    };
    let mut call = registration(KEY, "tools", &bind);
    call.scope = Some(serde_json::from_value(scope(registered)).unwrap());
    let rig = Rig::new(name, None, vec![]).await;
    if exact {
        use broca_core::tool_plane::LateResultsIntake as _;
        rig.store.register_group(&[call]).await.unwrap();
    } else {
        rig.store.register_calls(&[call]).unwrap();
    }
    let mut records = held_records(KEY, "tools");
    let Record::RunStart(start) = &mut records[0] else {
        panic!("expected a run")
    };
    start.scope = Some(scope(2));
    rig.seed(&bind, &records).await;
    let rig = rig.restart().await;
    let row = rig.store.registration("tools", KEY).unwrap().unwrap();
    assert_eq!(row.state == RegistrationState::DispatchScoped, exact);
    rig
}

fn terminal(epoch: u64) -> LateEntry {
    let mut answer = entry(kinds::RESULT, KEY, "answer");
    answer.scope_epoch = epoch;
    answer
}

#[tokio::test]
async fn only_a_missing_dispatch_epoch_can_use_the_confirmed_range() {
    for (name, exact, recorded, epoch, lookup, accepted) in [
        ("lower", false, 2, 2, false, true),
        ("inside", false, 2, 3, true, true),
        ("upper", false, 2, 5, true, true),
        ("before", false, 2, 1, false, false),
        ("future", false, 2, 6, true, false),
        ("same-as-run", true, 2, 3, false, false),
        ("exact", true, 3, 3, false, true),
        ("advanced", true, 3, 5, false, false),
        ("old-but-advanced", false, 3, 5, false, false),
    ] {
        let rig = scoped(&format!("late-range-{name}"), exact, recorded).await;
        let _puller = rig.puller("tools");
        if lookup {
            *rig.feed.confirmation.lock().unwrap() = Some(Ok(Some(5)));
        }
        rig.feed
            .replies(vec![reply(vec![terminal(epoch)], 1, false)]);
        rig.intake.tick("tools").await.unwrap();
        assert!(rig.feed.confirmation.lock().unwrap().is_none(), "{name}");
        assert_eq!(
            rig.delivery.delivered.lock().unwrap().len(),
            usize::from(accepted),
            "{name}"
        );
        assert_eq!(
            rig.delivery.unknown.lock().unwrap().len(),
            usize::from(!accepted),
            "{name}"
        );
        assert_eq!(rig.feed.acks(), vec![cursor(1)], "{name}");
    }
}

#[tokio::test]
async fn confirmation_outage_keeps_the_entry_for_a_later_pull() {
    let rig = scoped("late-no-confirmation", false, 2).await;
    let _puller = rig.puller("tools");
    *rig.feed.confirmation.lock().unwrap() = Some(Err("not synced".into()));
    rig.feed.replies(vec![reply(vec![terminal(4)], 1, false)]);
    rig.intake.tick("tools").await.unwrap();
    assert!(rig.feed.acks().is_empty());
    assert!(rig.delivery.delivered.lock().unwrap().is_empty());
    assert!(rig.delivery.unknown.lock().unwrap().is_empty());
    *rig.feed.confirmation.lock().unwrap() = Some(Ok(Some(5)));
    rig.feed.replies(vec![reply(vec![terminal(4)], 1, false)]);
    rig.intake.tick("tools").await.unwrap();
    assert_eq!(rig.delivery.delivered.lock().unwrap().len(), 1);
    assert_eq!(rig.feed.acks(), vec![cursor(1)]);
}

#[tokio::test]
async fn only_an_addressed_terminal_ends_the_wait_and_a_failed_write_prevents_ack() {
    let rig = scoped("late-mismatch-ack", false, 2).await;
    let _puller = rig.puller("tools");
    let mut other = terminal(3);
    other.custodian = "reserved:elsewhere".into();
    let mut update = terminal(3);
    update.kind = "held".into();
    update.event_id = "update".into();
    let mut wrong = terminal(3);
    wrong.scope_ref = "another-chat".into();
    wrong.kind = kinds::NOT_STARTED.into();
    let page = reply(
        vec![other, update, entry(kinds::RESULT, "lineage:77", "other")],
        3,
        false,
    );
    rig.feed.replies(vec![page]);
    rig.intake.tick("tools").await.unwrap();
    assert!(rig.delivery.delivered.lock().unwrap().is_empty());
    assert!(rig.delivery.unknown.lock().unwrap().is_empty());
    assert_eq!(rig.feed.acks(), vec![cursor(3)]);
    *rig.delivery.refuse.lock().unwrap() = Some("write failed".into());
    rig.feed.replies(vec![reply(vec![wrong.clone()], 4, false)]);
    rig.intake.tick("tools").await.unwrap();
    assert_eq!(rig.feed.acks(), vec![cursor(3)]);
    assert!(rig
        .store
        .receipt(&wrong.intake_key("tools"))
        .unwrap()
        .is_none());
    *rig.delivery.refuse.lock().unwrap() = None;
    rig.feed.fail_ack_once();
    for _ in 0..2 {
        rig.feed.replies(vec![reply(vec![wrong.clone()], 4, false)]);
        rig.intake.tick("tools").await.unwrap();
    }
    assert_eq!(rig.delivery.unknown.lock().unwrap().len(), 1);
    assert!(rig.delivery.delivered.lock().unwrap().is_empty());
    assert_eq!(rig.feed.acks(), vec![cursor(3), cursor(4)]);
}
