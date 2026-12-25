use super::*;

#[tokio::test]
async fn an_unanswered_recheck_cannot_take_back_this_callers_withdrawal() {
    for (name, follow_up) in [
        ("no-answer", Some(TrustObservation::NoAnswer)),
        ("malformed", Some(TrustObservation::InvalidStatus)),
        ("legacy", Some(TrustObservation::Legacy)),
        ("in-flight", None),
    ] {
        let disk_root = root(&format!("withdrawal-recheck-{name}"));
        let clock = Clock::new();
        let mut disk = DiskStore::new(disk_root.clone());
        let (stall, staged, release) = stall();
        disk.before_publish = Box::new(move |save| {
            if save.remembered_withdrawal {
                stall()?;
            }
            Ok(())
        });
        let reading = Arc::new(Notify::new());
        let r = reader(disk, &clock, {
            let (reading, follow_up) = (reading.clone(), follow_up.clone());
            move |_| {
                let (reading, follow_up) = (reading.clone(), follow_up.clone());
                async move {
                    reading.notify_one();
                    match follow_up {
                        Some(observation) => observation,
                        None => std::future::pending().await,
                    }
                }
            }
        });
        r.note_withdrawal();
        let mut answer = Box::pin(r.check());
        assert!(poll!(answer.as_mut()).is_pending());
        wait_for("withdrawal write to stall", staged.notified(), String::new).await;
        clock.advance(1_000);
        r.changed.send_replace(());
        assert!(poll!(answer.as_mut()).is_pending());
        wait_for("follow-up trust read", reading.notified(), String::new).await;
        if let Some(observation) = follow_up {
            wait_until("follow-up result", || {
                let state = r.state.lock().unwrap();
                ready(match &state.recent {
                    Some((_, seen)) if *seen == observation => Ok(()),
                    _ => Err("no follow-up result".into()),
                })
            })
            .await;
            assert!(poll!(answer.as_mut()).is_pending(), "{name}");
            if observation != TrustObservation::Legacy {
                assert_eq!(
                    r.check().await.decision,
                    TrustDecision::Unreadable,
                    "{name}"
                );
            }
        }
        clock.advance(2_000);
        r.changed.send_replace(());
        let answer = wait_for("the caller's 3 s limit", answer, String::new).await;
        assert_eq!(answer.decision, TrustDecision::Withdrawn, "{name}");
        assert!(!held_on_disk(&disk_root), "{name}");
        release.send(()).unwrap();
        saved(&r).await;
        assert!(held_on_disk(&disk_root), "{name}");
    }
}
