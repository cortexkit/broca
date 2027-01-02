use super::*;

pub(super) async fn drive(
    subject: &BrocaSubject,
    live: &Live,
    session: &str,
) -> Result<BrocaRoute, HarnessError> {
    replace(subject, live, session).await?;
    let first = subject
        .session_route(live, session, &subject.owner_stamp())
        .await?;
    broca_test_support::wait_until(
        "replacement start was acknowledged, with the old hold still open",
        || async {
            if live.state_root.join(START_CUT).is_file() {
                Ok(())
            } else {
                Err("Runner did not reach its start cut".to_owned())
            }
        },
    )
    .await;
    {
        let fixtures = subject.shared.key_search_fixtures.lock().unwrap();
        let fixture = &fixtures[session];
        assert!(fixture.holds.contains("hold-a"));
        assert!(
            fixture
                .events
                .iter()
                .all(|e| e["params"]["kind"] != "run_finished"),
            "{:?}",
            fixture.events
        );
    }
    assert_eq!(
        subject.shared.routed_http_requests.lock().unwrap()[session].len(),
        1
    );
    drop(first);
    replace(subject, live, session).await?;
    subject
        .session_route(live, session, &subject.owner_stamp())
        .await
}

async fn replace(subject: &BrocaSubject, live: &Live, session: &str) -> Result<(), HarnessError> {
    let before = live.recorded_broca()?;
    let daemon_pid = live
        .daemon
        .lock()
        .unwrap()
        .as_ref()
        .and_then(|child| child.id())
        .ok_or_else(|| HarnessError::new("key-search daemon already stopped"))?;
    if !live.cut_broca(daemon_pid)? {
        return Err(HarnessError::new("key-search cut did not kill a Runner"));
    }
    broca_test_support::wait_until("the daemon replaces the killed Runner", || async {
        let current = live.recorded_broca().map_err(|e| format!("{e:?}"))?;
        if (current.pid, current.start_time) == (before.pid, before.start_time) {
            return Err(format!("the old child {} is still registered", before.pid));
        }
        current
            .verified_process(daemon_pid)
            .map(|_| ())
            .map_err(|e| format!("{e:?}"))
    })
    .await;
    let mut fixtures = subject.shared.key_search_fixtures.lock().unwrap();
    let fixture = fixtures.get_mut(session).unwrap();
    fixture.restarts += 1;
    fixture.events.push(json!({"kind":"restart"}));
    Ok(())
}

pub(super) fn check_exchanges(events: &[Value]) {
    let searches: Vec<_> = events
        .iter()
        .enumerate()
        .filter(|(_, row)| row["kind"] == "account_for" && row["params"]["other_key"].is_object())
        .collect();
    let cuts: Vec<_> = events
        .iter()
        .enumerate()
        .filter(|(_, row)| row["kind"] == "restart")
        .collect();
    assert_eq!(searches.len(), 2, "{events:?}");
    assert_eq!(
        searches[0].1, searches[1].1,
        "restart changed the saved Routing question"
    );
    assert_eq!(cuts.len(), 2, "{events:?}");
    let admission = &searches[1].1["params"]["admission_id"];
    let starts: Vec<_> = events
        .iter()
        .enumerate()
        .filter(|(_, row)| {
            row["kind"] == "account_observe"
                && row["params"]["kind"] == "admission_started"
                && row["params"]["admission_id"] == *admission
        })
        .collect();
    assert_eq!(starts.len(), 2, "{events:?}");
    let id = &starts[0].1["params"]["event_id"];
    assert!(id.as_str().is_some_and(|id| !id.is_empty()));
    assert_eq!(
        &starts[1].1["params"]["event_id"], id,
        "replayed start got a new id"
    );
    let old_finish = events
        .iter()
        .position(|row| {
            row["kind"] == "account_observe"
                && row["params"]["kind"] == "run_finished"
                && row["params"]["admission_id"] == "admission-a"
        })
        .unwrap();
    assert!(
        searches[0].0 < cuts[0].0
            && cuts[0].0 < searches[1].0
            && searches[1].0 < starts[0].0
            && starts[0].0 < cuts[1].0
            && cuts[1].0 < starts[1].0
            && starts[1].0 < old_finish,
        "{events:?}"
    );
    eprintln!("Restart: two raw start observations carry event_id {id}; old admission finished after replay");
}
