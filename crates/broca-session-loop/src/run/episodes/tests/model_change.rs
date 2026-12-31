use super::*;
use broca_protocol::content::{ContentBlock, EncryptedReasoningFormat, MediaKind, MediaRef, Role};
use broca_provider::families::{
    anthropic_frozen_config, gemini_frozen_config, openai_responses_frozen_config,
};
use broca_provider::media_profile::{select_media_profile, set_frozen_media_profile, MediaQuirk};
use broca_provider::media_render::InlineMedia;
use broca_provider::spec::InputModalities;
use broca_provider::wire::FrozenRenderConfig;
use broca_session_store::codec::{Raw, Value as _};
use broca_session_store::record::{
    AccountQuestion, ModelChange, ModelChangePhase, ModelFollow, Placement, RunSettings,
};

async fn base<'a>(
    backend: &'a MemoryBackend,
    parts: &mut MemoryParts,
    provider: &str,
    frozen: &FrozenRenderConfig,
    reasoning: ContentBlock,
) -> (Session<&'a MemoryBackend>, Runs) {
    let mut store = session(backend, parts, &[]).await;
    let mut runs = Runs::new(&Shape::production(2), 0);
    let model = ModelHandle::new(provider, &frozen.wire_model_id);
    let config = parts.put(PartKind::RenderConfig, &json!(frozen)).unwrap();
    store
        .append(
            &[Record::SetupStub(SetupStub {
                parts: vec![config.clone()],
                model: model.clone(),
                tool_names: Vec::new(),
                render_key: Some(Digest([1; 32])),
            })],
            false,
        )
        .await
        .unwrap();
    for mut batch in runs.start("r") {
        for record in &mut batch {
            if let Record::RunStart(start) = record {
                start.model = model.clone();
                start.setup = vec![config.clone()];
                start.model_follow = Some(Box::new(ModelFollow { tier: None }));
            }
        }
        store.append(&batch, false).await.unwrap();
    }
    for mut batch in runs.tool_step("r", 1, 1) {
        for record in &mut batch {
            if let Record::Assistant(assistant) = record {
                let mut blocks = vec![reasoning.clone()];
                blocks.extend(assistant.message.content.clone());
                Arc::make_mut(&mut assistant.message).content = blocks;
                Arc::make_mut(&mut assistant.message).origin =
                    Message::assistant_from(Vec::new(), model.clone()).origin;
            }
        }
        store.append(&batch, false).await.unwrap();
    }
    (store, runs)
}

fn change(model: ModelHandle, setup: PartRef, renderer_version: u32) -> [Record; 2] {
    let id = broca_records::admission_id::second_admission_id("r", 11);
    let mut q: Value = serde_json::from_str(include_str!(
        "../../../../../broca-session-store/src/record/account_question/account_question.golden.json"
    )).unwrap();
    q["admission"]["params"]["run_id"] = json!("r");
    q["admission"]["params"]["admission_id"] = json!(id);
    q["admission"]["params"]["request_input_tokens"] = json!(100);
    q["admission"]["params"]["card"] = json!("never");
    let asked = ModelChange {
        run_id: "r".into(),
        generation: 1,
        step_id: 2,
        attempt: 0,
        at_ms: 10,
        phase: ModelChangePhase::Asked,
        question: Some(Box::new(
            AccountQuestion::read(Raw::Len(q.to_string().as_bytes())).unwrap(),
        )),
        settings: None,
        causes: Vec::new(),
    };
    let sending = ModelChange {
        phase: ModelChangePhase::Sending,
        question: None,
        settings: Some(Box::new(RunSettings {
            model,
            setup: vec![setup],
            renderer_version,
            render_identity: None,
            context_limit: None,
            service_tier: None,
            auth_selection: None,
            refusal_schedule: None,
            choices: None,
            admission_id: Some(id),
            render_key: Digest([2; 32]),
        })),
        ..asked.clone()
    };
    [
        Record::ModelChange(Box::new(asked)),
        Record::ModelChange(Box::new(sending)),
    ]
}

async fn request<W: Writer>(writer: &W, parts: &dyn Parts) -> CallOptions {
    let conversation = writer.conversation();
    let mut prompt = Vec::new();
    for ordinal in 1..=conversation.placed {
        prompt.push((*writer.window_message_whole(ordinal).await.unwrap()).clone());
    }
    let mut opts = CallOptions::new(prompt);
    opts.render_episodes = Arc::new(RenderHistory::from(render_episodes(writer, parts).unwrap()));
    opts.target_model = writer
        .operations()
        .run
        .as_ref()
        .and_then(|run| run.start.as_ref())
        .map(|start| start.model.clone());
    opts
}

#[tokio::test]
async fn model_change_first_request_renders_tool_history_like_a_new_run() {
    let reasoning = ContentBlock::Reasoning {
        text: "synthetic thinking".into(),
        signature: Some("fixture-signature".into()),
    };
    let opaque = json!({
        "type": "reasoning", "id": "rs_fixture", "summary": [],
        "encrypted_content": "fixture-signature",
    });
    let cases = [
        (
            "anthropic",
            MediaQuirk::Anthropic,
            anthropic_frozen_config("claude-opus-4-8"),
            anthropic_frozen_config("claude-sonnet-4-6"),
            reasoning.clone(),
        ),
        (
            "openai",
            MediaQuirk::Openai,
            openai_responses_frozen_config("gpt-5.3"),
            openai_responses_frozen_config("gpt-5.4"),
            ContentBlock::RedactedReasoning {
                data: opaque.to_string().into(),
                provider_format: Some(EncryptedReasoningFormat::OpenAiResponses),
            },
        ),
        (
            "google",
            MediaQuirk::Google,
            gemini_frozen_config("gemini-2.5-pro"),
            gemini_frozen_config("gemini-3-pro-preview"),
            reasoning,
        ),
    ];
    for (provider, quirk, source, mut target, reasoning) in cases {
        const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII=";
        let image = MediaRef {
            kind: MediaKind::Image,
            mime: "image/png".into(),
            byte_size: 68,
            sha256: "1".repeat(64),
            width: Some(1),
            height: Some(1),
        };
        let profile = select_media_profile(
            target.family_id,
            Some(quirk),
            &target.wire_model_id,
            InputModalities {
                image: Some(true),
                ..Default::default()
            },
            Some(100_000),
        );
        set_frozen_media_profile(&mut target, profile);
        let changed_backend = MemoryBackend::default();
        let fresh_backend = MemoryBackend::default();
        let mut parts = MemoryParts::default();
        let (mut changed, _) = base(
            &changed_backend,
            &mut parts,
            provider,
            &source,
            reasoning.clone(),
        )
        .await;
        let (mut fresh, mut runs) =
            base(&fresh_backend, &mut parts, provider, &source, reasoning).await;
        let model = ModelHandle::new(provider, &target.wire_model_id);
        let render = parts.put(PartKind::RenderConfig, &json!(target)).unwrap();

        let mut closing = Runs::new(&Shape::production(2), fresh.conversation().placed);
        let end = closing
            .finish("r", 2)
            .into_iter()
            .flatten()
            .find(|record| matches!(record, Record::RunEnd(_)))
            .unwrap();
        fresh
            .append(
                &[
                    end,
                    Record::SetupStub(SetupStub {
                        parts: vec![render.clone()],
                        model: model.clone(),
                        tool_names: Vec::new(),
                        render_key: Some(Digest([2; 32])),
                    }),
                ],
                false,
            )
            .await
            .unwrap();
        for mut batch in runs.start("next") {
            for record in &mut batch {
                if let Record::RunStart(start) = record {
                    start.model = model.clone();
                    start.setup = vec![render.clone()];
                }
            }
            if let Some(input) = batch.iter().find_map(|record| match record {
                Record::Input(input) => Some(input),
                _ => None,
            }) {
                let mut steer = input.clone();
                steer.run_id = "r".into();
                steer.placement = Placement::Steer;
                steer.submission_id = None;
                let mut steered = batch.clone();
                let index = steered
                    .iter()
                    .position(|record| matches!(record, Record::Input(_)))
                    .unwrap();
                steered[index] = Record::Input(steer);
                if let Some(facts) = steered.iter_mut().find_map(|record| match record {
                    Record::EntryFacts(facts) => Some(facts),
                    _ => None,
                }) {
                    Arc::make_mut(facts).run_id = Some("r".into());
                }
                changed.append(&steered, false).await.unwrap();
            }
            fresh.append(&batch, false).await.unwrap();
        }
        changed
            .append(&change(model, render, target.renderer_version), true)
            .await
            .unwrap();

        let mut from_change = request(&changed, &parts).await;
        let mut from_fresh = request(&fresh, &parts).await;
        assert_eq!(from_change.render_episodes.episodes.len(), 2, "{provider}");
        // Give both wire renderers the same prepared image, as the live media layer does.
        for request in [&mut from_change, &mut from_fresh] {
            assert_eq!(request.prompt[0].role, Role::User);
            request.prompt[0]
                .content
                .push(ContentBlock::Media(image.clone()));
        }
        let family = broca_provider::registry::wire_family(target.family_id);
        // The families do not all drop earlier signed blocks. Compare each
        // with that same family's real new-run render, not a shared policy.
        assert!(from_change
            .prompt
            .iter()
            .flat_map(|message| &message.content)
            .any(|block| {
                match block {
                    ContentBlock::Reasoning {
                        signature: Some(signature),
                        ..
                    } => signature.as_str() == "fixture-signature",
                    ContentBlock::RedactedReasoning { data, .. } => {
                        data.contains("fixture-signature")
                    }
                    _ => false,
                }
            }));
        let media = [InlineMedia {
            reference: &image,
            base64: PNG,
            tool: false,
        }];
        let changed_body = family.render_with_media(&target, &from_change, &media);
        let fresh_body = family.render_with_media(&target, &from_fresh, &media);
        assert_eq!(
            std::str::from_utf8(&changed_body).unwrap(),
            std::str::from_utf8(&fresh_body).unwrap(),
            "{provider}"
        );
        assert!(
            std::str::from_utf8(&changed_body).unwrap().contains(PNG),
            "{provider}"
        );
    }
}

#[tokio::test]
async fn model_change_next_run_compares_with_the_last_cache_reached_request() {
    let backend = MemoryBackend::default();
    let mut parts = MemoryParts::default();
    let old = anthropic_frozen_config("claude-opus-4-8");
    let new = openai_responses_frozen_config("gpt-5.4");
    let (mut store, mut runs) = base(
        &backend,
        &mut parts,
        "anthropic",
        &old,
        ContentBlock::Text {
            text: "first step".into(),
        },
    )
    .await;
    let next = ModelHandle::new("openai", &new.wire_model_id);
    let setup = parts.put(PartKind::RenderConfig, &json!(new)).unwrap();
    store
        .append(&change(next, setup, new.renderer_version), true)
        .await
        .unwrap();
    store.seal(None, 100).await.unwrap();
    let accepted = crate::run::accepted_run(&store, "r").await.unwrap();
    assert_eq!(accepted.start.unwrap().model.model_id, old.wire_model_id);

    let mut closing = runs.finish("r", 2);
    for batch in &mut closing {
        for record in batch {
            if let Record::Attempt(attempt) = record {
                attempt.reached_cache = Some(true);
            }
        }
    }
    for batch in closing {
        store.append(&batch, false).await.unwrap();
    }
    for batch in runs.start("next") {
        store.append(&batch, false).await.unwrap();
    }
    let accepted = crate::run::accepted_run(&store, "r").await.unwrap();
    assert_eq!(accepted.start.unwrap().model.model_id, new.wire_model_id);
    assert_eq!(store.operations().last_send_run.as_deref(), Some("r"));
}
