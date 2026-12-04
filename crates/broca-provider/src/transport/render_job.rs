use super::*;

impl<F: WireFamily + 'static> RenderJob<F> {
    pub(super) fn render(self) -> Result<RenderedRequest, Box<ProviderError>> {
        let mut provenance = broca_protocol::render_provenance::RenderProvenance::default();
        // This scan is deliberately in the same blocking job as rendering: it walks the entire
        // prompt to preserve aliases from historical tool calls on every resumed step.
        let mut tools = std::borrow::Cow::Borrowed(self.opts.tools.as_slice());
        if let Some(so) = &self.frozen.structured_output {
            if so.mode == broca_protocol::structured_output::Mode::SubmitTool {
                // The renderer and response restoration both receive this map, so the
                // structured-output declaration is allocated exactly once with the other tools.
                tools
                    .to_mut()
                    .push(crate::structured_output::submit_tool(so.schema()));
            }
        }
        let name_map = Arc::new(crate::tool_name_alias::map_for(
            &self.frozen,
            &tools,
            &self.opts.prompt,
        ));
        let body = if let Some(prepared) = &self.prepared {
            // A credited retry re-sends the refused request as edited, never a new render.
            prepared.body.clone()
        } else if let Some(renderer) = &self.media_renderer {
            // A media render builds its own tool-name map: this callback API carries no shared map.
            renderer(
                &serde_json::to_value(&*self.frozen).expect("frozen render config serializes"),
                &self.opts,
                self.media_render_tags,
                true,
                Some(&mut provenance),
            )?
        } else {
            let body = self.family.render_with_shared_name_map(
                &self.frozen,
                &self.opts,
                Some(&mut provenance),
                &name_map,
            );
            crate::media_request::check_body_without_media(&self.frozen, &self.opts.media_fit, body)
                .map_err(crate::media_request::prepare_refusal)?
        };
        let endpoint = self.family.endpoint_with_tool_notes(
            &self.frozen,
            &self.auth,
            body,
            crate::turn_system::tool_addition::renders_native(&self.opts),
        );
        if crate::media_request::retry_body_blocked(&self.opts.media_fit, &endpoint.body) {
            return Err(crate::media_request::prepare_refusal(
                crate::media_request::PrepareError::RetryBlocked,
            ));
        }
        if self.frozen.family_id == crate::spec::WireFamilyId::OpenAiChat {
            failure::check_chat_endpoint_url(&endpoint.url)?;
        } else {
            check_endpoint_url(&endpoint.url)?;
        }
        self.credential_hosts.check(&self.auth, &endpoint.url)?;
        let mut request = PreparedHttpRequest::from(endpoint);
        request.ephemeral_session = self.opts.ephemeral_session;
        request.negotiated_media = self.opts.media_fit.managed();
        request.quota_observer = self.quota_observer;
        request.cache_provenance = Some(Arc::new(provenance));
        request.cache_session = self
            .cache_session
            .map(|session| (session, Arc::clone(&self.frozen)));
        request.codex_wire = self.frozen.chatgpt_wire.is_some();
        request.auth_revision = self.auth_revision;
        if request.codex_wire {
            let frozen = Arc::clone(&self.frozen);
            let target_model = self.opts.target_model.clone();
            let names = Arc::clone(&name_map);
            request.completed_output = Some(Arc::new(move |assistant| {
                crate::families::openai_responses::completed_output_as_input(
                    &frozen,
                    target_model.as_ref(),
                    &names,
                    assistant,
                )
            }));
        }
        request.family = Some(self.frozen.family_id);
        request.subscription_auth = self.subscription_auth;
        request.service_tier = self
            .frozen
            .service_tier_request
            .clone()
            .map(|tier| (self.frozen.family_id, tier));
        if let Some(context) = &self.opts.step_context {
            request.session_address = context.session_address.clone();
            request.run_id = Some(context.run_id.clone());
            request.credential_id = context.credential_id.clone();
            request.account_ref = context.account_ref.clone();
        }
        request.wire_model_id = Some(self.frozen.wire_model_id.clone());
        request.cache_model = self
            .cache_provider
            .map(|provider| format!("{provider}/{}", self.frozen.wire_model_id));
        match &self.prepared {
            // The retry's body carries the credit, which a dump never holds.
            Some(prepared) => {
                request.send_once = true;
                request.credit = prepared
                    .secret
                    .clone()
                    .map(broca_protocol::provider::FallbackCredit::new);
                maybe_dump_rendered_request(&prepared.masked(), &self.opts, self.step_id)
            }
            None => {
                maybe_dump_rendered_request(&request.body, &self.opts, self.step_id);
                if let Some(kept) = &self.kept {
                    *kept.lock().unwrap() = Some((self.step_id, request.body.clone()));
                }
            }
        }
        let request_digest = RequestDigest::of(&request.body);
        Ok(RenderedRequest {
            request,
            name_map,
            request_digest,
        })
    }
}

/// THE EARLY RETURN MUST STAY ABOVE EVERY LINE BELOW IT.
///
/// Nothing after this point is free: the filename is built, the path joined, and `body` is
/// refcount-bumped and moved into a closure handed to a blocking thread. All of that is work
/// whose only purpose is to be discarded when the dump is off, which is every production run --
/// this fires once per model step on the hot path.
///
/// The hazard is that the wrong version is a one-line edit no reviewer would flag: hoisting the
/// clone or the filename above the gate reads identically to leaving it below, and the dump file
/// produced is byte-identical either way. The artefact cannot witness the work done to produce
/// it, so nothing downstream would ever notice the regression -- hence this note rather than a
/// test, which would have to observe a refcount to see the difference at all.
pub(super) fn maybe_dump_rendered_request(body: &Bytes, opts: &CallOptions, step_id: StepId) {
    if opts.ephemeral_session {
        return;
    }
    let Some(dir) = dump_request_dir() else {
        return;
    };
    DUMP_WARNING.call_once(|| {
        tracing::warn!(
            target: "transport",
            "WARNING: BROCA_DUMP_REQUEST_DIR '{}' receives unredacted request bodies containing prompts and tool arguments",
            dir.display()
        );
    });
    let dir = dir.to_path_buf();
    let fallback_run_id = now_millis().to_string();
    let filename = request_dump_filename(opts.step_context.as_ref(), &fallback_run_id, step_id.0);
    let path = dir.join(filename);
    let body = body.clone();
    let write_dump = move || {
        if let Err(error) = create_dump_dir(&dir) {
            tracing::warn!(
                target: "transport",
                "could not create BROCA_DUMP_REQUEST_DIR '{}': {error}",
                dir.display()
            );
            return;
        }
        if let Err(error) = write_dump_file(&path, &body) {
            tracing::warn!(
                target: "transport",
                "could not write rendered request dump '{}': {error}",
                path.display()
            );
            return;
        }
        maybe_schedule_dump_retention_sweep(&dir);
    };
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        std::mem::drop(spawn_blocking_on(&handle, JobKind::Dump, write_dump));
    } else {
        std::mem::drop(broca_owner_only::thread::spawn(write_dump));
    }
}
