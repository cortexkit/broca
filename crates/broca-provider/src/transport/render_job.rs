use super::*;

/// `frozen` with the step's lowered output cap applied, or the same allocation when no cap changes.
pub(super) fn step_frozen(
    frozen: Arc<FrozenRenderConfig>,
    opts: &CallOptions,
) -> Arc<FrozenRenderConfig> {
    match frozen.for_step(opts) {
        std::borrow::Cow::Borrowed(_) => frozen,
        std::borrow::Cow::Owned(lowered) => Arc::new(lowered),
    }
}

/// Immutable, whole-request input for one blocking render. All expensive input stays behind
/// shared handles; the closure is the sole owner that releases its prompt snapshot.
pub(super) struct RenderJob<F: WireFamily + 'static> {
    pub(super) quota_observer: Option<Arc<dyn crate::quota::QuotaObserver>>,
    pub(super) cache_session: Option<Arc<cache_runtime::Session>>,
    pub(super) request_shapes: Option<broca_core::request_shape::RequestShapes>,
    pub(super) cache_provider: Option<String>,
    /// The step's target model when its retired-model refusal is recognised; see
    /// [`super::opencode_gateway::retirement_target`].
    pub(super) retirement_target: Option<ModelHandle>,
    pub(super) subscription_auth: bool,
    pub(super) media_renderer: Option<Arc<broca_core::provider::MediaRequestRenderer>>,
    pub(super) media_render_tags: bool,
    pub(super) auth_revision: u64,
    pub(super) family: Arc<F>,
    pub(super) frozen: Arc<FrozenRenderConfig>,
    pub(super) auth: Arc<AuthHandle>,
    pub(super) credential_hosts: CredentialHosts,
    pub(super) opts: Arc<CallOptions>,
    pub(super) step_id: StepId,
    /// Where the rendered body is kept for a credited retry, when the episode can make one.
    pub(super) kept: Option<credited_retry::KeptRequests>,
    /// A credited retry's body, sent in place of a render.
    pub(super) prepared: Option<credited_retry::Prepared>,
    pub(super) drafted: Option<DraftedBody>,
}

pub(super) struct DraftedBody {
    opts: std::sync::Weak<CallOptions>,
    frozen: Arc<FrozenRenderConfig>,
    rendered: Body,
    shape: Arc<broca_core::request_shape::RequestShape>,
}

pub(super) struct RenderedRequest {
    pub(super) request: PreparedHttpRequest,
    pub(super) name_map: Arc<crate::tool_name_alias::ToolNameMap>,
    pub(super) request_digest: RequestDigest,
}

struct Body {
    bytes: Vec<u8>,
    provenance: broca_protocol::render_provenance::RenderProvenance,
    name_map: Arc<crate::tool_name_alias::ToolNameMap>,
}

struct BodyRender<'a> {
    family: &'a dyn WireFamily,
    frozen: &'a FrozenRenderConfig,
    opts: &'a CallOptions,
    media_renderer: Option<&'a broca_core::provider::MediaRequestRenderer>,
    media_render_tags: bool,
}

impl BodyRender<'_> {
    fn render(
        self,
        prepared: Option<&credited_retry::Prepared>,
    ) -> Result<Body, Box<ProviderError>> {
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
            self.frozen,
            &tools,
            &self.opts.prompt,
        ));
        let bytes = if let Some(prepared) = prepared {
            // A credited retry re-sends the refused request as edited, never a new render.
            prepared.body.clone()
        } else if let Some(renderer) = self.media_renderer {
            // A media render builds its own tool-name map: this callback API carries no shared map.
            renderer(
                &serde_json::to_value(self.frozen).expect("frozen render config serializes"),
                self.opts,
                self.media_render_tags,
                true,
                Some(&mut provenance),
            )?
        } else {
            let body = self.family.render_with_shared_name_map(
                self.frozen,
                self.opts,
                Some(&mut provenance),
                &name_map,
            );
            crate::media_request::check_body_without_media(self.frozen, &self.opts.media_fit, body)
                .map_err(crate::media_request::prepare_refusal)?
        };
        Ok(Body {
            bytes,
            provenance,
            name_map,
        })
    }
}

impl<F: WireFamily + 'static> LiveProvider<F> {
    pub(super) async fn draft_shape(
        &self,
        opts: &Arc<CallOptions>,
    ) -> Option<broca_core::request_shape::DraftedShape> {
        let (routed_model, frozen) = self.step_render(opts, None);
        let opts = Arc::clone(opts);
        let family = Arc::clone(&self.family);
        let media_renderer = self.media_renderer.read().unwrap().clone();
        let media_render_tags = self.media_render_tags.load(Ordering::Relaxed);
        let draft = tokio::task::spawn_blocking(move || {
            let rendered = BodyRender {
                family: &*family,
                frozen: &frozen,
                opts: &opts,
                media_renderer: media_renderer.as_deref(),
                media_render_tags,
            }
            .render(None)
            .ok()?;
            let shape = Arc::new(
                crate::cache_evidence::request_shape::from_body(frozen.family_id, &rendered.bytes)
                    .ok()?,
            );
            Some(DraftedBody {
                opts: Arc::downgrade(&opts),
                frozen,
                rendered,
                shape,
            })
        })
        .await
        .ok()??;
        let shape = Arc::clone(&draft.shape);
        *self.drafted.lock().unwrap() = Some(draft);
        Some(broca_core::request_shape::DraftedShape {
            shape,
            routed_model,
        })
    }
}

impl<F: WireFamily + 'static> RenderJob<F> {
    pub(super) fn render(self) -> Result<RenderedRequest, Box<ProviderError>> {
        let draft = self.drafted.filter(|draft| {
            self.prepared.is_none()
                && draft.opts.ptr_eq(&Arc::downgrade(&self.opts))
                && draft.frozen == self.frozen
        });
        let (
            Body {
                bytes: body,
                provenance,
                name_map,
            },
            shape,
        ) = match draft {
            Some(draft) => (draft.rendered, Some(draft.shape)),
            None => (
                BodyRender {
                    family: &*self.family,
                    frozen: &self.frozen,
                    opts: &self.opts,
                    media_renderer: self.media_renderer.as_deref(),
                    media_render_tags: self.media_render_tags,
                }
                .render(self.prepared.as_ref())?,
                None,
            ),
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
        request.retirement_target = self.retirement_target;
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
        if self.prepared.is_none() {
            if let Some(shapes) = self.request_shapes {
                let shape = shape.or_else(|| {
                    crate::cache_evidence::request_shape::from_body(
                        self.frozen.family_id,
                        &request.body,
                    )
                    .ok()
                    .map(Arc::new)
                });
                if let Some(shape) = shape {
                    shapes.remember(request_digest.sha256.clone(), shape);
                }
            }
        }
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
