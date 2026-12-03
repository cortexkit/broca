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
        let body = if let Some(renderer) = &self.media_renderer {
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
        maybe_dump_rendered_request(&request.body, &self.opts, self.step_id);
        let request_digest = RequestDigest::of(&request.body);
        Ok(RenderedRequest {
            request,
            name_map,
            request_digest,
        })
    }
}
