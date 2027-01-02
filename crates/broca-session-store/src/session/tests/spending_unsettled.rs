use super::restore_boundary::run_start;
use super::session_hold::Root;
use super::*;
use crate::record::{Pause, UnsettledWait};
use crate::session::moves::Export;
use broca_protocol::PauseReason;
use broca_records::floor::{KNOWN_FEATURES, SPENDING_UNSETTLED_FEATURE};

fn wait() -> Pause {
    Pause {
        run_id: "run".into(),
        reason: PauseReason::SpendingUnsettled,
        ts_ms: None,
        error: None,
        account_limit: None,
        spend_limit: None,
        routing_admission: None,
        unsettled: Some(Box::new(UnsettledWait::new(3, 30_003, 4, None).unwrap())),
    }
}

#[test]
fn spending_unsettled_requires_v41_by_name_after_seal_and_move() {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(Cipher::None);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&[run_start("run")], true).await.unwrap();
        let mut invalid = wait();
        invalid.unsettled = None;
        assert!(matches!(
            session.append(&[Record::Pause(invalid)], true).await,
            Err(SessionError::InvalidUnsettledWait(_))
        ));
        assert!(!session.head().names(SPENDING_UNSETTLED_FEATURE));
        let seq = session
            .append(&[Record::Pause(wait())], true)
            .await
            .unwrap();
        assert!(session.head().names(SPENDING_UNSETTLED_FEATURE));
        session.seal(None, 10).await.unwrap();
        session.close().await.unwrap();

        let opened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(
            opened
                .newest_pause("run")
                .await
                .unwrap()
                .map(|(seq, record)| (seq, (*record).clone())),
            Some((seq, wait()))
        );
        let staging = Root::new();
        let receiver = Root::new();
        let class = receiver.0.join("session-store-durable");
        let export = Export::pinned(&store, &addr(), opened.head_version(), "durable", &key)
            .await
            .unwrap();
        export.stage(&staging.0, &addr(), &key).await.unwrap();
        let previous = &KNOWN_FEATURES[..KNOWN_FEATURES.len() - 1];
        assert!(matches!(
            export.activate_with_features(&staging.0, &class, &addr(), &key, &receiver.0, previous),
            Err(crate::session::moves::Error::Invalid(reason)) if reason.contains("record-fields/v41")
        ));
        assert!(!class.exists());
        export
            .activate_with_features(
                &staging.0,
                &class,
                &addr(),
                &key,
                &receiver.0,
                KNOWN_FEATURES,
            )
            .unwrap();
        opened.close().await.unwrap();
    });
}
