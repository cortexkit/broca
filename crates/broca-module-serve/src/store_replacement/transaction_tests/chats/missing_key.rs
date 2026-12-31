use std::cell::Cell;
use std::rc::Rc;

use crate::store_key::restore::ConfirmedAbsent;
use crate::store_replacement::transaction_tests::{observe, Boundary};
use crate::store_replacement::{CheckError, KeyRequirements};

use super::*;

#[tokio::test]
async fn start_installs_mixed_or_all_absent_chats_once_and_never_opens_the_marked_chat() {
    for keep_one in [true, false] {
        let rig = Rig::new(false);
        let available = DeploymentKey::new(7, &[42; 32]);
        let lost = DeploymentKey::new(8, &[19; 32]);
        let closed = Chat::create(&rig.entry(), "lost", &lost, &[]).await;
        let readable = if keep_one {
            Some(Chat::create(&rig.entry(), "readable", &available, &[]).await)
        } else {
            None
        };
        let files = snapshot(&rig.entry());
        let is_closed_history = |path: &str| {
            ["heads", "logs", "objects"]
                .iter()
                .any(|group| path.starts_with(&format!("{group}/{}/", closed.addr.0)))
        };
        rig.seal();
        rig.place().await.unwrap();
        let keys = || {
            Ok(PreparationKeys {
                deployment: Arc::new(available.duplicate_for_worker()),
                status: KeyStatus::Settled,
                absent: ConfirmedAbsent::for_test([8]),
            })
        };
        let hit = Rc::new(Cell::new(false));
        let observer = observe({
            let hit = hit.clone();
            move |at, _| {
                if at == Boundary::Step("before absent key mark") {
                    hit.set(true);
                    return Err(CheckError::NotFinished);
                }
                Ok(())
            }
        });
        let attempt = || Attempt {
            keys: Some(&keys),
            ..Attempt::default()
        };
        assert_eq!(rig.start(&attempt()).await, Err(CheckError::NotFinished));
        drop(observer);
        assert!(hit.get());
        assert!(!rig.live().exists());

        let first = attempt();
        rig.start(&first).await.unwrap();
        let needs = if keep_one {
            KeyRequirements::from([vec![7], vec![8]])
        } else {
            KeyRequirements::from([vec![8]])
        };
        assert_eq!(first.required.get(), Some(&needs));
        rig.acknowledged();
        let backend = LocalBackend::new(rig.live());
        assert!(backend.restore_key_absent(&closed.addr).unwrap());
        assert_eq!(
            backend.stored_sessions().unwrap().len(),
            if keep_one { 2 } else { 1 }
        );
        let mark = format!(
            "heads/{}/{}",
            closed.addr.0,
            broca_session_store::backend::RESTORE_KEY_ABSENT
        );
        let live_before_restart = snapshot(&rig.live());
        assert!(files
            .iter()
            .filter(|(path, _)| is_closed_history(path))
            .eq(live_before_restart
                .iter()
                .filter(|(path, _)| is_closed_history(path) && *path != &mark)));
        let never_ask = || panic!("a finished restore does not load keys again");
        let repeated = Attempt {
            keys: Some(&never_ask),
            ..Attempt::default()
        };
        rig.start(&repeated).await.unwrap();
        assert_eq!(repeated.counts(), (0, 0, 0));
        assert_eq!(snapshot(&rig.live()), live_before_restart);
        assert!(
            Session::view(&backend, closed.addr.clone(), closed.triple(), &lost)
                .await
                .is_err()
        );
        if let Some(readable) = readable {
            readable.view(&rig.live(), &available).await;
        }
        let new = Chat::create(&rig.live(), "new", &available, &[]).await;
        new.view(&rig.live(), &available).await;
    }
}
