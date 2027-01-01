use super::{
    addr, deployment, input,
    restore_boundary::{attempt, run_end, run_start, step_end},
    session_hold::Root,
    triple,
};
use crate::backend::{LocalBackend, SessionBackend as _};
use crate::codec::{Digest, Message as _, Raw, Value as _};
use crate::fold::operations::{Operations, RecordedSettings};
use crate::keys::Cipher;
use crate::record::{
    AccountQuestion, AuthRefrozen, ModelChange, ModelChangePhase, ModelChangePhase::*, ModelFollow,
    PartKind, Record, RunSettings, SetupStub,
};
use crate::session::store_features::SegmentFeatures;
use crate::session::Session;
use crate::setup::SetupStore;
use broca_records::floor::{KNOWN_FEATURES, MODEL_CHANGE_FEATURE};
use serde_json::json;

cipher_tests!(
    model_change_restore_fences_a_backup_with_an_earlier_head,
    model_change_reopen_keeps_new_episode_and_restores_refreeze,
    model_change_step_end_settles_without_done,
    model_change_writer_reopens_after_each_explicit_outcome,
    model_change_partial_seals_keep_two_boundaries_in_original_order,
    model_change_repair_keeps_surviving_model_boundaries_at_their_positions
);

fn phases() -> (ModelChange, ModelChange, ModelChange) {
    phases_at(1, 1)
}

fn phases_at(generation: u64, step_id: u64) -> (ModelChange, ModelChange, ModelChange) {
    let run_id = "r";
    let id = broca_records::admission_id::second_admission_id(run_id, generation + 7);
    let mut q: serde_json::Value = serde_json::from_str(include_str!(
        "../../record/account_question/account_question.golden.json"
    ))
    .unwrap();
    q["admission"]["params"]["admission_id"] = json!(id);
    q["admission"]["params"]["run_id"] = json!(run_id);
    q["admission"]["params"]["request_input_tokens"] = json!(100);
    q["admission"]["params"]["card"] = json!("never");
    let question = AccountQuestion::read(Raw::Len(q.to_string().as_bytes())).unwrap();
    let base = ModelChange {
        run_id: run_id.into(),
        generation,
        step_id,
        attempt: 0,
        at_ms: 100,
        phase: Asked,
        question: Some(Box::new(question)),
        settings: None,
        causes: Vec::new(),
    };
    let Record::RunStart(old) = run_start(run_id) else {
        unreachable!()
    };
    let mut model = old.model;
    model.model_id = "model-b".into();
    let sending = ModelChange {
        phase: Sending,
        at_ms: 110,
        question: None,
        settings: Some(Box::new(RunSettings {
            model,
            setup: Vec::new(),
            renderer_version: 2,
            render_identity: None,
            context_limit: Some(200),
            service_tier: Some("fast".into()),
            auth_selection: Some(json!({"credential_id": "new"})),
            refusal_schedule: None,
            choices: Some(json!({"config": {"variant": "new"}})),
            admission_id: Some(id),
            render_key: Digest([7; 32]),
        })),
        ..base.clone()
    };
    let failed = ModelChange {
        phase: Failed,
        at_ms: 120,
        question: None,
        causes: vec![json!({"code": "fixture"})],
        ..base.clone()
    };
    (base, sending, failed)
}

#[test]
fn model_change_rejects_reusing_a_generation_after_a_settled_change() {
    let Record::RunStart(mut start) = run_start("r") else {
        unreachable!()
    };
    start.model_follow = Some(Box::new(ModelFollow { tier: None }));
    let (asked, sending, _) = phases_at(2, 1);
    let done = ModelChange {
        phase: Done,
        settings: None,
        ..sending.clone()
    };
    let dropped = ModelChange {
        phase: Dropped,
        question: None,
        ..asked.clone()
    };

    for mut settled in [
        vec![Record::ModelChange(Box::new(dropped))],
        vec![
            Record::ModelChange(Box::new(sending.clone())),
            Record::ModelChange(Box::new(done)),
        ],
        vec![Record::ModelChange(Box::new(sending)), step_end("r")],
    ] {
        settled.insert(0, Record::ModelChange(Box::new(asked.clone())));
        let mut state = Operations::default();
        state.apply(&Record::RunStart(start.clone())).unwrap();
        assert_eq!(state.check_model_changes(&settled), Ok(true));
        for record in &settled {
            state.apply(record).unwrap();
        }

        for generation in [1, 2, 3] {
            let (question, _, _) = phases_at(generation, 2);
            let proposed = [Record::ModelChange(Box::new(question))];
            assert_eq!(
                state.check_model_changes(&proposed),
                if generation > asked.generation {
                    Ok(true)
                } else {
                    Err("model change phases are out of order")
                },
                "after {:?}, proposed generation {generation}",
                state.run.as_ref().unwrap().model_change().unwrap().phase,
            );
        }
    }
}

#[test]
fn model_change_step_end_without_a_cache_send_keeps_the_previous_settings_reference() {
    let mut state = Operations::default();
    state.apply_at(Some(1), &run_start("r")).unwrap();
    let (_, sending, _) = phases();
    state
        .apply_at(Some(2), &Record::ModelChange(Box::new(sending)))
        .unwrap();
    state.apply_at(Some(3), &attempt("r", 2, 130)).unwrap();
    state.apply_at(Some(4), &run_end("r")).unwrap();
    state.apply_at(Some(5), &run_start("next")).unwrap();
    assert!(state.run.as_ref().unwrap().model_placement().is_none());

    state.apply_at(Some(6), &step_end("next")).unwrap();

    assert_eq!(state.last_send_settings_seq, Some(3));
    assert_eq!(state.last_send_run.as_deref(), Some("r"));
}

#[test]
fn model_change_last_send_reference_alone_fences_the_checkpoint() {
    futures::executor::block_on(async {
        let root = Root::new();
        let store = LocalBackend::for_state_root(&root.0, &root.0);
        let key = deployment(Cipher::None);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let mut state = Operations::default();
        assert!(state.last_send_settings_seq.is_none());
        assert!(!session.head().names(MODEL_CHANGE_FEATURE));
        assert!(root.features().is_empty());

        // A new run can replace the run state without replacing the last cache send.
        // Supply only that checkpoint field and no segment that could name the format.
        state.last_send_settings_seq = Some(3);
        session
            .fence_checkpoint(&state, SegmentFeatures::default())
            .await
            .unwrap();

        assert!(session.head().names(MODEL_CHANGE_FEATURE));
        assert!(root
            .features()
            .iter()
            .any(|name| name == MODEL_CHANGE_FEATURE));
    });
}

fn model_change_restore_fences_a_backup_with_an_earlier_head(cipher: Cipher) {
    use crate::session::moves::{Error, Export};
    use crate::session::restore::{self, Finding, Restored};
    use broca_records::floor::{FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME};

    futures::executor::block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let Record::RunStart(mut start) = run_start("r") else {
            unreachable!()
        };
        start.model_follow = Some(Box::new(ModelFollow { tier: None }));
        session
            .append(&[Record::RunStart(start), input("before change")], true)
            .await
            .unwrap();
        let (old_head, _) = store.read_stored_head(&addr()).unwrap().unwrap();
        assert!(!session.head().names(MODEL_CHANGE_FEATURE));

        let (asked, sending, _) = phases();
        let sending = Record::ModelChange(Box::new(sending));
        let at = session
            .append(
                &[Record::ModelChange(Box::new(asked)), sending.clone()],
                true,
            )
            .await
            .unwrap();
        session.close().await.unwrap();
        let (_, version) = store.read_stored_head(&addr()).unwrap().unwrap();

        // Keep the later log but use the head copied before that log grew. No sealed
        // segment or checkpoint contains the change, and the backup lacks the root floors.
        store
            .write_head(&addr(), &old_head, Some(version), version + 1)
            .await
            .unwrap();
        drop(store);
        let backup = Root::new();
        let location = backup.0.join("restored");
        // The source path's durable floor is cached in this process. Restore at a new path.
        std::fs::rename(&root.0, &location).unwrap();
        std::fs::remove_file(location.join(FORMAT_FLOOR_FILENAME)).unwrap();
        std::fs::remove_file(location.join(FEATURE_FLOOR_FILENAME)).unwrap();
        let store = LocalBackend::new(&location);
        assert!(matches!(
            restore::check_staged(&store, &addr(), &key).await.unwrap(),
            Some(Finding::Refused(_))
        ));
        let restored = restore::restore(&store, &addr(), &key, 200).await.unwrap();
        assert!(
            matches!(
                restored,
                Restored::Repaired {
                    written: Some(_),
                    cut: None,
                    ..
                }
            ),
            "{restored:?}"
        );
        assert!(store.floor_covers(&[MODEL_CHANGE_FEATURE]).unwrap());

        let view = Session::view(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(view.head().names(MODEL_CHANGE_FEATURE));
        assert_eq!(view.ledger_record(at + 1).await.unwrap(), Some(sending));

        let export = Export::pinned(&store, &addr(), view.head_version(), "durable", &key)
            .await
            .unwrap();
        let staging = Root::new();
        export.stage(&staging.0, &addr(), &key).await.unwrap();
        let receiver = Root::new();
        let class = receiver.0.join("session-store-durable");
        let previous: Vec<_> = KNOWN_FEATURES
            .iter()
            .copied()
            .filter(|name| *name != MODEL_CHANGE_FEATURE)
            .collect();
        assert!(matches!(
            export.activate_with_features(&staging.0, &class, &addr(), &key, &receiver.0, &previous),
            Err(Error::Invalid(reason)) if reason.contains(MODEL_CHANGE_FEATURE)
        ));
        assert!(!class.exists());
    });
}

fn model_change_partial_seals_keep_two_boundaries_in_original_order(cipher: Cipher) {
    futures::executor::block_on(async {
        for cut_index in 0..3 {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let mut runs = crate::synthetic::Runs::new(&crate::synthetic::Shape::production(2), 0);
            for mut batch in runs.start("r") {
                for record in &mut batch {
                    if let Record::RunStart(start) = record {
                        start.model_follow = Some(Box::new(ModelFollow { tier: None }));
                    }
                }
                session.append(&batch, true).await.unwrap();
            }
            let mut cuts = Vec::new();
            for step in 1..=3 {
                if step != 1 {
                    let (asked, mut sending, _) = phases_at(step - 1, step);
                    let settings = sending.settings.as_mut().unwrap();
                    settings.render_key = Digest([step as u8; 32]);
                    settings.model.model_id = format!("model-{step}");
                    session
                        .append(
                            &[
                                Record::ModelChange(Box::new(asked)),
                                Record::ModelChange(Box::new(sending)),
                            ],
                            true,
                        )
                        .await
                        .unwrap();
                }
                let batches = if step == 3 {
                    runs.finish("r", step)
                } else {
                    runs.tool_step("r", step, 1)
                };
                for batch in batches {
                    let first = session.append(&batch, true).await.unwrap();
                    if let Some(at) = batch
                        .iter()
                        .position(|record| matches!(record, Record::Assistant(_)))
                    {
                        cuts.push(first + at as u64);
                    }
                }
            }
            let episodes = |conversation: &crate::fold::conversation::Conversation| {
                conversation
                    .sealed_episodes
                    .iter()
                    .chain(&conversation.episodes)
                    .map(|episode| (episode.run_id.clone(), episode.start, episode.render_key))
                    .collect::<Vec<_>>()
            };
            let before = episodes(&session.conversation);
            assert_eq!(
                before,
                vec![
                    ("r".into(), 1, None),
                    ("r".into(), 4, Some(Digest([2; 32]))),
                    ("r".into(), 6, Some(Digest([3; 32])))
                ]
            );
            session.seal(Some(cuts[cut_index]), 205).await.unwrap();
            session.close().await.unwrap();
            let mut session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(episodes(&session.conversation), before);
            assert!(session.conversation.copied_model_boundaries.is_empty());
            let second_cut = (cut_index != 2).then_some(cuts[2]);
            session.seal(second_cut, 206).await.unwrap();
            session.close().await.unwrap();
            let reopened = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(episodes(&reopened.conversation), before);
        }
    });
}

fn model_change_repair_keeps_surviving_model_boundaries_at_their_positions(cipher: Cipher) {
    use crate::backend::{MemoryBackend, SessionBackend as _};
    use crate::session::recover::Recovery;

    futures::executor::block_on(async {
        for damaged in [0, 2, 3] {
            let backend = MemoryBackend::default();
            let key = deployment(cipher);
            let mut session = Session::create(&backend, addr(), triple(), &key, false)
                .await
                .unwrap();
            let mut runs = crate::synthetic::Runs::new(&crate::synthetic::Shape::production(2), 0);
            for mut batch in runs.start("r") {
                for record in &mut batch {
                    if let Record::RunStart(start) = record {
                        start.model_follow = Some(Box::new(ModelFollow { tier: None }));
                    }
                }
                session.append(&batch, true).await.unwrap();
            }
            session
                .require_record_feature(MODEL_CHANGE_FEATURE)
                .await
                .unwrap();
            let (asked, sending, _) = phases();
            let irrelevant = || {
                Record::Billed(crate::record::Billed {
                    run_id: "different-run".repeat(12),
                })
            };
            let batches = [
                vec![irrelevant()],
                vec![Record::ModelChange(Box::new(asked))],
                vec![Record::ModelChange(Box::new(sending))],
                vec![irrelevant()],
            ];
            let (log, start) = session.open_log();
            let mut broken = start;
            // Write potential crash survivors without marking their bytes durable.
            // A writer normally makes model changes durable before proceeding.
            for (at, batch) in batches.into_iter().chain(runs.finish("r", 1)).enumerate() {
                let offset = session.encoder.offset();
                let packet = session
                    .encoder
                    .batch(&batch)
                    .unwrap()
                    .into_written(&mut session.encoder);
                backend
                    .append_log(&addr(), &log, &packet, offset, session.version, false)
                    .await
                    .unwrap();
                if at == damaged {
                    broken = offset + 60;
                }
            }
            drop(session);
            let end = backend.log_end(&addr(), &log).await.unwrap();
            let mut body = backend.read_log(&addr(), &log, 0..end).await.unwrap();
            body[broken as usize] ^= 0x40;
            backend.set_log(&addr(), &log, body);
            let Recovery::Recovered(recovery) =
                Session::recover(&backend, addr(), &triple(), &key, 500)
                    .await
                    .unwrap()
            else {
                panic!("expected a repaired log")
            };
            assert!(recovery.loss_aware);
            let mut opened = Session::load(&backend, addr(), &triple(), &key)
                .await
                .unwrap();
            let expected = (damaged != 2).then_some(Digest([7; 32]));
            assert_eq!(opened.conversation.render_key, expected);
            assert_eq!(
                opened.conversation.episodes.len(),
                if expected.is_some() { 2 } else { 1 }
            );
            opened.seal(None, 501).await.unwrap();
            opened.close().await.unwrap();
            let reopened = Session::load(&backend, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(reopened.conversation.render_key, expected);
            assert_eq!(
                reopened.conversation.episodes.len(),
                if expected.is_some() { 2 } else { 1 }
            );
        }
    });
}

fn model_change_reopen_keeps_new_episode_and_restores_refreeze(cipher: Cipher) {
    // A refused request of the new model, and a choice that was overtaken before any request.
    for outcome in [Failed, Dropped] {
        restores_the_old_settings(cipher, outcome);
    }
}

fn restores_the_old_settings(cipher: Cipher, outcome: ModelChangePhase) {
    futures::executor::block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let Record::RunStart(mut start) = run_start("r") else {
            unreachable!()
        };
        start.model_follow = Some(Box::new(ModelFollow { tier: None }));
        start.run_choices = Some(json!({
            "config": {
                "variant": "old",
                "asked_context_limit": 400,
                "provider_options": {"old_option": true},
                "work_class": "kept"
            },
            "transport": {"old_route": true}
        }));
        let setup_key = key.setup_key_for(key.new_sessions()).unwrap();
        let setup = SetupStore::new(&store, &setup_key);
        let (old_system, _) = setup
            .put(PartKind::SystemText, b"synthetic old instructions")
            .await
            .unwrap();
        let (old_render, _) = setup
            .put(PartKind::RenderConfig, br#"{"test_renderer":"model-a"}"#)
            .await
            .unwrap();
        let (new_render, _) = setup
            .put(PartKind::RenderConfig, br#"{"test_renderer":"model-b"}"#)
            .await
            .unwrap();
        let old_key = Digest([3; 32]);
        start.setup.extend([old_system, old_render.clone()]);
        let mut timeline = RecordedSettings::new(1, &start);
        let refreeze = Record::AuthRefrozen(AuthRefrozen {
            replaces: None,
            run_id: "r".into(),
            ts_ms: None,
            auth_selection: json!({"credential_id": "old-refrozen"}),
        });
        session
            .append(
                &[
                    Record::SetupStub(SetupStub {
                        parts: start.setup.clone(),
                        model: start.model.clone(),
                        tool_names: Vec::new(),
                        render_key: Some(old_key),
                    }),
                    Record::RunStart(start.clone()),
                    input("original input"),
                    refreeze.clone(),
                ],
                true,
            )
            .await
            .unwrap();

        let (asked, mut sending, failed) = phases();
        sending
            .settings
            .as_mut()
            .unwrap()
            .setup
            .push(new_render.clone());
        let asked = Record::ModelChange(Box::new(asked));
        let sending = Record::ModelChange(Box::new(sending));
        let returned = Record::ModelChange(Box::new(ModelChange {
            phase: outcome,
            causes: if outcome == Failed {
                failed.causes.clone()
            } else {
                Vec::new()
            },
            ..failed
        }));
        session
            .append(&[asked, sending.clone()], true)
            .await
            .unwrap();
        assert!(session.head().names(MODEL_CHANGE_FEATURE));
        session.seal(None, 115).await.unwrap();
        let pin = session.head_version();
        session.close().await.unwrap();

        use crate::session::moves::{Error, Export};
        let export = Export::pinned(&store, &addr(), pin, "durable", &key)
            .await
            .unwrap();
        let staging = Root::new();
        export.stage(&staging.0, &addr(), &key).await.unwrap();
        let receiver_root = Root::new();
        let class = receiver_root.0.join("session-store-durable");
        let previous: Vec<_> = KNOWN_FEATURES
            .iter()
            .copied()
            .filter(|name| *name != MODEL_CHANGE_FEATURE)
            .collect();
        assert!(
            matches!(export.activate_with_features(&staging.0, &class, &addr(), &key, &receiver_root.0, &previous),
            Err(Error::Invalid(reason)) if reason.contains(MODEL_CHANGE_FEATURE))
        );
        assert!(!class.exists());
        assert!(receiver_root.features().is_empty());
        export
            .activate_with_features(
                &staging.0,
                &class,
                &addr(),
                &key,
                &receiver_root.0,
                KNOWN_FEATURES,
            )
            .unwrap();
        let receiver = LocalBackend::for_state_root(&class, &receiver_root.0);
        let moved = Session::view(&receiver, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(
            moved
                .operations
                .run
                .as_ref()
                .unwrap()
                .start
                .as_ref()
                .unwrap()
                .model
                .model_id,
            "model-b"
        );
        assert_eq!(moved.conversation.render_config, Some(new_render.clone()));

        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        let run = session.operations.run.as_ref().unwrap();
        assert_eq!(run.start.as_ref().unwrap().model.model_id, "model-b");
        assert_eq!(run.replaced_setup(), start.setup.as_slice());
        assert_eq!(
            run.start.as_ref().unwrap().setup,
            std::slice::from_ref(&new_render)
        );
        assert_eq!(session.conversation.render_config, Some(new_render));
        let installed_choices = json!({"config": {"variant": "new", "work_class": "kept"}});
        assert_eq!(
            run.start.as_ref().unwrap().run_choices.as_ref(),
            Some(&installed_choices)
        );
        assert!(
            run.refrozen_auth.is_none(),
            "the old account cannot survive Sending"
        );
        assert_eq!(session.conversation.episodes.len(), 2);
        assert_eq!(session.conversation.episodes[1].start, 2);
        assert_eq!(
            session.conversation.episodes[1].render_key,
            Some(Digest([7; 32]))
        );

        session
            .append(std::slice::from_ref(&returned), true)
            .await
            .unwrap();
        let run = session.operations.run.as_ref().unwrap();
        assert_eq!(run.start.as_ref(), Some(start.as_ref()));
        assert_eq!(
            run.refrozen_auth,
            Some(json!({"credential_id": "old-refrozen"}))
        );
        assert_eq!(session.conversation.episodes.len(), 1);
        assert_eq!(session.conversation.render_config, Some(old_render));
        assert_eq!(session.conversation.render_key, Some(old_key));

        timeline.observe(2, &refreeze);
        timeline.observe(4, &sending);
        timeline.observe(6, &returned);
        assert_eq!(timeline.at(3).unwrap().start.model, start.model);
        assert_eq!(timeline.at(4).unwrap().start.model.model_id, "model-b");
        assert_eq!(
            timeline.at(4).unwrap().start.run_choices.as_ref(),
            Some(&installed_choices)
        );
        assert!(timeline.at(5).unwrap().refrozen_auth.is_none());
        assert_eq!(timeline.at(6).unwrap().refrozen_auth, run.refrozen_auth);
    });
}

fn model_change_step_end_settles_without_done(cipher: Cipher) {
    futures::executor::block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let Record::RunStart(mut start) = run_start("r") else {
            unreachable!()
        };
        start.model_follow = Some(Box::new(ModelFollow { tier: None }));
        session
            .append(&[Record::RunStart(start), input("original input")], true)
            .await
            .unwrap();
        let (asked, sending, failed) = phases();
        let mut synthetic = crate::synthetic::Runs::new(&crate::synthetic::Shape::production(2), 1);
        let attempt = synthetic
            .finish("r", 1)
            .into_iter()
            .flatten()
            .find(|record| matches!(record, Record::Attempt(_)))
            .unwrap();
        let asked_seq = session
            .append(
                &[
                    Record::ModelChange(Box::new(asked)),
                    Record::ModelChange(Box::new(sending)),
                    attempt,
                    step_end("r"),
                ],
                true,
            )
            .await
            .unwrap();
        session.close().await.unwrap();
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        let dropped = ModelChange {
            phase: Dropped,
            causes: Vec::new(),
            ..failed.clone()
        };
        for change in [failed, dropped] {
            assert!(session
                .append(&[Record::ModelChange(Box::new(change))], true)
                .await
                .is_err());
        }
        assert_eq!(
            session
                .operations
                .run
                .as_ref()
                .unwrap()
                .start
                .as_ref()
                .unwrap()
                .model
                .model_id,
            "model-b"
        );
        assert_eq!(
            session.operations.last_send_settings_seq,
            Some(asked_seq + 2)
        );
    });
}

fn model_change_writer_reopens_after_each_explicit_outcome(cipher: Cipher) {
    futures::executor::block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let Record::RunStart(mut start) = run_start("r") else {
            unreachable!()
        };
        let old_model = start.model.clone();
        start.model_follow = Some(Box::new(ModelFollow { tier: None }));
        session
            .append(&[Record::RunStart(start), input("original input")], true)
            .await
            .unwrap();
        let (asked, sending, _) = phases();
        let dropped = ModelChange {
            phase: Dropped,
            question: None,
            ..asked.clone()
        };
        for change in [asked, dropped] {
            let phase = change.phase;
            session
                .append(&[Record::ModelChange(Box::new(change))], true)
                .await
                .unwrap();
            session.close().await.unwrap();
            session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            let run = session.operations.run.as_ref().unwrap();
            assert_eq!(run.model_change().unwrap().phase, phase);
            assert_eq!(run.start.as_ref().unwrap().model, old_model);
            assert_eq!(session.conversation.episodes.len(), 1);
        }
        let (mut second, _, _) = phases();
        second.generation += 1;
        let sending = ModelChange {
            generation: second.generation,
            ..sending
        };
        let done = ModelChange {
            phase: Done,
            settings: None,
            ..sending.clone()
        };
        session
            .append(
                &[
                    Record::ModelChange(Box::new(second)),
                    Record::ModelChange(Box::new(sending)),
                    Record::ModelChange(Box::new(done)),
                ],
                true,
            )
            .await
            .unwrap();
        session.close().await.unwrap();
        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        let run = reopened.operations.run.as_ref().unwrap();
        assert_eq!(run.model_change().unwrap().phase, Done);
        assert_eq!(run.start.as_ref().unwrap().model.model_id, "model-b");
        assert!(run.replaced_setup().is_empty());
        assert_eq!(reopened.conversation.episodes.len(), 2);
    });
}

#[test]
fn model_change_codec_requires_exact_fields_for_each_phase() {
    let (asked, sending, failed) = phases();
    let done = ModelChange {
        phase: Done,
        settings: None,
        ..sending.clone()
    };
    let dropped = ModelChange {
        phase: Dropped,
        ..done.clone()
    };
    for record in [asked, sending, failed, done.clone(), dropped] {
        assert_eq!(ModelChange::decode(&record.encode()).unwrap(), record);
    }
    let missing_causes = ModelChange {
        phase: Failed,
        ..done.clone()
    };
    assert!(ModelChange::decode(&missing_causes.encode()).is_err());
    let missing_step = ModelChange { step_id: 0, ..done };
    assert!(ModelChange::decode(&missing_step.encode()).is_err());
}
