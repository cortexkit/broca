use super::*;
use broca_session_store::{backend::LocalBackend, keys::DeploymentKey, setup::SetupStore};

#[tokio::test]
#[ignore = "opens the writer's parked chats with an independent reader; set BROCA_ROLLBACK_IN"]
async fn key_search_released_reader_opens_the_exported_chats() {
    let input = std::env::var_os("BROCA_ROLLBACK_IN")
        .map(std::path::PathBuf::from)
        .expect("set BROCA_ROLLBACK_IN to the writer's exported fixture root");
    let identity = BindIdentity::new("/project", "broca", "s");
    let triple = broca_session_store::head::SessionTriple {
        project_root: "/project".into(),
        harness: "broca".into(),
        session: "s".into(),
    };
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let dir = input.join(name);
        let backend: &'static LocalBackend = Box::leak(Box::new(LocalBackend::for_state_root(
            dir.join("session-store-durable"),
            &dir,
        )));
        let key = DeploymentKey::new(1, &[5; 32]).creating(cipher);
        let session = Session::load(
            backend,
            SessionAddr("0123456789abcdef".into()),
            &triple,
            &key,
        )
        .await
        .expect("open the newer writer's exact fixture, including its seal");
        let saved = session.operations().run.as_ref().expect("the parked run");
        let run_id = saved.run_id.clone();
        assert_eq!(saved.paused, Some(PauseReason::SpendCheck));
        assert!(saved.key_search().is_some());
        assert!(saved.step_spend_question().is_none());
        let start = saved.start.as_ref().unwrap();
        let setup_key = key.setup_key_for(cipher).unwrap();
        let store = SetupStore::new(backend, &setup_key);
        let mut parts = MemoryParts::default();
        for part in &start.setup {
            parts
                .parts
                .insert(part.digest, store.get(part).await.unwrap().to_vec());
        }
        let frozen = broca_session_loop::run::run_config_of_start(start, &parts)
            .expect("the exported chat includes all mandatory frozen run settings");
        assert_eq!(
            frozen.frozen_render_config,
            json!({"render_config":"stateless"})
        );

        let f = Fixture::with_deployment(
            &run_id,
            &format!("rollback-reader-{name}"),
            Lane::Api,
            vec![],
            key,
        )
        .await;
        configure(&f, vec![allow(Some("ordinary-hold"))]);
        let mut actor = StoreActor::new(
            identity.clone(),
            session,
            f.executor.clone(),
            Box::new(SharedParts::new(Box::new(parts))),
        )
        .with_readers(Arc::new(move || backend))
        .with_retention_clock(f.clock.clone());
        actor
            .recovery_start(actor.unfinished_run().unwrap())
            .unwrap_or_else(|error| panic!("{name}: recovery settings are unreadable: {error:?}"));
        actor.recover().await;
        let deadline = actor
            .spend_deadline()
            .unwrap_or_else(|| panic!("{name}: spending wake was not armed"));
        f.set_time(deadline);
        actor.wake_spend_limit().await;
        assert!(
            actor.run.is_some(),
            "{name}: the spending wake did not dispatch"
        );
        actor.run_current_to_end().await;
        let questions = asked(&f);
        assert_eq!(
            questions.len(),
            1,
            "{name}: {questions:?}; records={:?}",
            actor
                .session
                .ledger_tail_until(|record| matches!(record, Record::RunStart(_)))
                .await
        );
        assert!(questions[0].get("card").is_none());
        assert_eq!(questions[0]["credential_id"], PRESENT);
        assert_eq!(questions[0]["request_id"], run_id);
        assert_eq!(f.count_sends(), 1, "{name}");
        assert!(actor.unfinished_run().is_none());
        assert!(f.executor.walls.lock().unwrap().is_empty());
        assert_eq!(
            f.executor.budget.released.lock().unwrap().as_slice(),
            &[(run_id, "ordinary-hold".into())]
        );
        eprintln!("{name}: one ordinary Tracker question, one model request, one released hold, zero account continuations");
        actor.session.close().await.unwrap();
    }
}
