use super::{
    addr, assert_named, assert_root_requires_model_choice, block_on, deployment, following,
    refresh, run_end, run_start, triple, Cipher, LocalBackend, Record, Root, Session,
    MODEL_CHOICE_FEATURE,
};
use crate::idindex::IdKind;
use crate::session::moves::{Error, Export};
use broca_records::floor::{
    session_formats_read, FORMAT_FEATURES, HARNESS_EXPORT_FEATURE, HARNESS_FREEZE_FEATURE,
    KNOWN_FEATURES,
};

cipher_tests!(
    live_moves_require_model_choice_only_with_evidence,
    sealed_moves_require_model_choice_only_with_evidence,
);

fn live_moves_require_model_choice_only_with_evidence(cipher: Cipher) {
    check_moves(cipher, false);
}

fn sealed_moves_require_model_choice_only_with_evidence(cipher: Cipher) {
    check_moves(cipher, true);
}

fn check_moves(cipher: Cipher, seal: bool) {
    assert_eq!(MODEL_CHOICE_FEATURE, "record-fields/v29");
    assert_eq!(FORMAT_FEATURES[34], MODEL_CHOICE_FEATURE);
    assert!(session_formats_read().contains(&MODEL_CHOICE_FEATURE));
    let older: Vec<_> = KNOWN_FEATURES
        .iter()
        .copied()
        .take_while(|&name| name != MODEL_CHOICE_FEATURE)
        .collect();
    for (follows, timed) in [(false, false), (true, false), (false, true)] {
        block_on(check_move(cipher, seal, follows, timed, &older));
    }
}

async fn check_move(cipher: Cipher, seal: bool, follows: bool, timed: bool, older: &[&str]) {
    let source = Root::new();
    let staged = Root::new();
    let destination = Root::new();
    let store = LocalBackend::new(&source.0);
    let key = deployment(cipher);
    let mut session = Session::create(&store, addr(), triple(), &key, false)
        .await
        .unwrap();
    let start = if follows {
        following("run", "standard")
    } else {
        run_start("run")
    };
    let accepted = refresh(1, timed);
    let first = session
        .append(&[start.clone(), accepted.clone(), run_end("run")], true)
        .await
        .unwrap();
    if seal {
        session.seal(None, 12).await.unwrap();
        assert!(session.open_log_records().await.unwrap().is_empty());
    }
    let needs_choice = follows || timed;
    let required: Vec<_> = needs_choice
        .then_some(MODEL_CHOICE_FEATURE)
        .into_iter()
        .collect();
    assert_named(&session, cipher, &required).await;
    if needs_choice {
        assert_root_requires_model_choice(&source);
    } else {
        assert!(source.features().is_empty());
        assert!(source.format().is_none());
    }
    // This is the requirement used to decide whether the destination can read the moved chat,
    // before the freeze and export records themselves have been written.
    let mut move_requirements = vec![HARNESS_FREEZE_FEATURE, HARNESS_EXPORT_FEATURE];
    move_requirements.extend(&required);
    assert_eq!(session.features_after_move(), move_requirements);

    let version = session.head_version();
    session.close().await.unwrap();
    let export = Export::pinned(&store, &addr(), version, "durable", &key)
        .await
        .unwrap();
    let export = Export::decode(&export.encode(), &addr(), &key).unwrap();
    assert_eq!(export.head(&addr(), &key).unwrap().0.features, required);
    export.stage(&staged.0, &addr(), &key).await.unwrap();

    let class = destination.0.join("session-store-durable");
    let old_activation =
        export.activate_with_features(&staged.0, &class, &addr(), &key, &destination.0, older);
    if needs_choice {
        let Err(Error::Invalid(reason)) = old_activation else {
            panic!("expected a reader-feature refusal, got {old_activation:?}");
        };
        assert_eq!(
            reason,
            r#""unsupported reader feature in store format: record-fields/v29""#
        );
        assert!(!class.exists());
        assert!(destination.features().is_empty());
        assert!(destination.format().is_none());
        export
            .activate(&staged.0, &class, &addr(), &key, &destination.0)
            .unwrap();
        assert!(destination
            .features()
            .contains(&MODEL_CHOICE_FEATURE.to_owned()));
        assert_eq!(
            destination.format().unwrap(),
            b"{\"floors\":{\"sessions\":35}}\n"
        );
    } else {
        old_activation.unwrap();
        assert!(!destination
            .features()
            .contains(&MODEL_CHOICE_FEATURE.to_owned()));
        assert_eq!(
            destination.format().unwrap(),
            b"{\"floors\":{\"sessions\":8}}\n"
        );
    }

    let receiver = LocalBackend::for_state_root(&class, &destination.0);
    let reopened = Session::view(&receiver, addr(), &triple(), &key)
        .await
        .unwrap();
    assert_named(&reopened, cipher, &required).await;
    assert_eq!(reopened.features_after_move(), move_requirements);
    let found_start = reopened.find_run_start("run").await.unwrap().unwrap();
    assert_eq!(Record::RunStart(Box::new(found_start)), start);
    assert_eq!(
        reopened
            .find_id(IdKind::RefreshGeneration, "1")
            .await
            .unwrap(),
        [(first + 1, accepted)]
    );
}
