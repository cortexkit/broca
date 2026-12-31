//! Refusals of a send whose run can't be resolved, through the real serve path: each request
//! goes over the wire into `serve_connection`, into the registry, to the session's actor and on to
//! an executor that refuses the run before it starts, exactly as the module's executor refuses one
//! whose model or variant it can't resolve. The error body that comes back is pinned byte for
//! byte.
//!
//! Every refusal is sent four ways: to a session kept in today's storage and to one kept in the
//! new storage, each with and without a fetch plan. The session-store, plan-carrying send is the one
//! Core makes (session class `consult`, a fetch plan and a scope stamp). One cause must reach the
//! caller as one body whichever way it was sent: the same code, detail and class.
//!
//! Set `BROCA_RESOLUTION_REFUSAL_SAMPLES` to a folder to also write each body there, named
//! `<case>.<storage>.<plan>.json`, before the bodies are compared.
//!
//! A module that is stopping refuses every request with one body too, whichever path refused it,
//! and a keyed resend it refused is answered from the record after the restart.
//!
//! A routing module's refusal to choose an account reaches the caller with an outer code that says
//! whether to wait, directly and for a queued send refused at its own admission. Set
//! `BROCA_ACCOUNT_WAIT_SAMPLES` to a folder to write those bodies there.
//!
//! An ordered send that starts its own run on an idle session, refused at that run's admission,
//! is answered `pending` and ends with the refusal. Set `BROCA_ORDERED_REFUSAL_SAMPLES` to a
//! folder to write its bodies there.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use broca_core::{FileLeaseStore, OutputEvent, RunError};
use broca_module::executor::{RunExecutor, StoreRunEnd, StoreRunError, StoreRunJob, StoreRunMode};
use broca_module::{DefaultOpener, LineageRegistry};
use broca_module_serve::{serve_connection, ServeEnd};
use serde_json::{json, Value};
use subc_protocol::session::ModuleControlRequest;
use subc_protocol::{
    BindIdentity as SubcBindIdentity, Flags, Frame, FrameType, ModuleHelloAckBody, Principal,
    Priority, RouteTarget, PROTOCOL_VERSION,
};
use subc_transport::{read_frame, write_frame};
use tokio::sync::mpsc;

/// The session class Core's consults are sent with, which the module keeps in the session store.
const CONSULT: &str = "consult";

/// Refuses every run before it starts with the error it holds, on both storages, as the module's
/// executor refuses a run whose model or variant it can't resolve: on today's storage through the
/// admission acknowledgement, in the session store as the run's admission error. Holding no error,
/// it runs a send to completion instead: on today's storage its start (with the send's key) and a
/// completed end, in the session store the new loop over a provider answering one text step.
struct Refusing {
    error: Mutex<Option<RunError>>,
    /// When set, a run this executor admits waits for it before answering its first step (on
    /// today's storage, before its end), so a later send queues behind a running run.
    hold: Mutex<Option<Arc<tokio::sync::Notify>>>,
    close_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
}

impl Refusing {
    fn error(&self) -> Option<RunError> {
        self.error.lock().unwrap().clone()
    }
}

#[async_trait]
impl RunExecutor for Refusing {
    async fn on_session_close(&self, _: &broca_protocol::BindIdentity) {
        let gate = self.close_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.notified().await;
        }
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        if let Some(error) = self.error() {
            return StoreRunEnd {
                parts: job.parts,
                result: Err(StoreRunError::Admission(error)),
            };
        }
        // Run the send through the new loop over a scripted provider that answers one text step,
        // as the module's executor runs a store session's run.
        use broca_session_loop::writer::Writer;
        let StoreRunJob {
            mut req,
            control,
            mut writer,
            mut parts,
            mode,
            ..
        } = job;
        let provider = Gated {
            inner: broca_core::provider::StubProvider::new(vec![text_step("answered")]),
            hold: self.hold.lock().unwrap().clone(),
        };
        let result = async {
            let tools = broca_core::StubToolPlane::new();
            let now = || 1;
            let seams = broca_session_loop::run::Seams {
                ordered: None,
                steer_yields: None,
                provider: &provider,
                tools: &tools,
                bind: req.session.clone(),
                out: Some(&out),
                cancel: control.cancel.clone().unwrap_or_default(),
                stop: Default::default(),
                held: None,
                approval: &broca_core::AllowAll,
                hook_plane: None,
                now_ms: &now,
                session_address: None,
                compaction_plane: control.compaction_plane.as_deref(),
                compaction_session: None,
                compaction_changes: true,
                keep_warm: None,
                account_reports: None,
                max_same_account_wait: Default::default(),
                auth_selection: None,
                step_progress: control.step_progress.clone(),
                accepting_drain: None,
                model_call_ready: None,
                shutdown_seal: None,
                pause_for_auth_at_start: None,
                account_continue: None,
            };
            match mode {
                StoreRunMode::Fresh => {
                    let admission = broca_session_loop::admit::admission(
                        &mut req,
                        &control,
                        &provider,
                        writer.operations(),
                        Some(1),
                    )
                    .map_err(StoreRunError::Admission)?;
                    broca_session_loop::run::run(&mut writer, parts.as_mut(), admission, &seams)
                        .await
                }
                StoreRunMode::Seal(cause) => {
                    broca_session_loop::seal(&mut writer, parts.as_ref(), &seams, cause).await
                }
                _ => broca_session_loop::run::resume(&mut writer, parts.as_ref(), &seams).await,
            }
            .map_err(StoreRunError::Loop)
        }
        .await;
        StoreRunEnd { parts, result }
    }
}

/// One model step that answers `text` and finishes.
fn text_step(text: &str) -> Vec<broca_protocol::NormalizedEvent> {
    use broca_protocol::content::{AssistantMessage, ContentBlock, FinishReason};
    use broca_protocol::{MessageId, ProviderControl, Usage};
    vec![
        broca_protocol::NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId("a1".into()),
                content: vec![ContentBlock::Text { text: text.into() }],
            },
        }),
        broca_protocol::NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage {
                input_tokens: Some(100),
                output_tokens: Some(20),
                ..Usage::default()
            },
            finish_reason: FinishReason::Stop,
            retries_used: 0,
        }),
    ]
}

struct Rig {
    dir: PathBuf,
    /// Whether dropping the rig removes its state root; a rig whose root a later rig reopens
    /// leaves it.
    remove_dir: bool,
    executor: Arc<Refusing>,
    registry: Arc<LineageRegistry>,
    reader: tokio::io::ReadHalf<tokio::io::DuplexStream>,
    writer: tokio::io::WriteHalf<tokio::io::DuplexStream>,
    _serve: tokio::task::JoinHandle<Result<ServeEnd, broca_module_serve::serve::ServeIoError>>,
    corr: u64,
    channel: u16,
}

impl Drop for Rig {
    fn drop(&mut self) {
        if self.remove_dir {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

impl Rig {
    /// A module on a fresh state root.
    async fn start(tag: &str) -> Self {
        let dir = broca_test_support::scratch_root().join(format!(
            "broca-resolution-refusal-{}-{tag}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        broca_core::media_uploads::create_upload_directories(&dir).unwrap();
        Self::open(dir).await
    }

    /// A module serving the state root `dir` as it is, as a restarted module does.
    async fn open(dir: PathBuf) -> Self {
        let executor = Arc::new(Refusing {
            error: Mutex::new(None),
            hold: Mutex::new(None),
            close_gate: Mutex::new(None),
        });
        let runtime = broca_module::store_open::StoreRuntime::open(
            &dir,
            broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
            executor.clone() as Arc<dyn RunExecutor>,
            Duration::from_millis(100),
        )
        .await
        .unwrap();
        let opener = DefaultOpener::new(
            Arc::new(FileLeaseStore::new(dir.join("leases"))),
            executor.clone(),
            Arc::new(broca_module::store_open::StoreSlot::loaded(Arc::new(
                runtime,
            ))),
        )
        .with_idle_ttl(Duration::from_millis(100));
        let registry = LineageRegistry::new(Arc::new(opener));
        let store = Arc::new(broca_store::SqliteStore::open(dir.join("store.db")).unwrap());
        broca_store::session_refs::migrate(
            &dir.join("store.db"),
            &broca_store::session_refs::StoredSessions::new(&dir),
        )
        .unwrap();
        registry.set_session_address_inventory(store);
        let registry = Arc::new(registry);
        registry.set_plan_admitter(Arc::new(super::plan_admission::CountingAdmitter::default()));
        let (client, server) = tokio::io::duplex(256 * 1024);
        let (mut reader, mut writer) = tokio::io::split(client);
        let (server_read, server_write) = tokio::io::split(server);
        let served = registry.clone();
        let serve = tokio::spawn(async move {
            serve_connection(
                server_read,
                server_write,
                "broca",
                served.clone(),
                served,
                broca_module_serve::serve::VaultGauge::not_in_use(),
            )
            .await
        });
        let hello = read_frame(&mut reader).await.unwrap().unwrap();
        let ack = Frame::build(
            FrameType::HelloAck,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            hello.header.corr,
            serde_json::to_vec(&ModuleHelloAckBody {
                resume_token: None,
                negotiated_ver: PROTOCOL_VERSION,
                subc_ops: vec![],
                // The daemon attests scopes, as Core's routes carry them.
                subc_capabilities: vec![subc_protocol::scope::CAP_SCOPES_V1.into()],
                storage: None,
                machine_id: None,
            })
            .unwrap(),
        )
        .unwrap();
        write_frame(&mut writer, &ack).await.unwrap();
        Self {
            dir,
            remove_dir: true,
            executor,
            registry,
            reader,
            writer,
            _serve: serve,
            corr: 1,
            channel: 0,
        }
    }

    async fn request(&mut self, channel: u16, body: Value) -> Frame {
        self.corr += 1;
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            channel,
            u32::from(channel != 0),
            self.corr,
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap();
        write_frame(&mut self.writer, &frame).await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), read_frame(&mut self.reader))
            .await
            .expect("a reply")
            .unwrap()
            .unwrap()
    }

    /// Binds a new route to a new session `session`, stamped with Core's principal and a head
    /// scope it owns, and returns the route's channel.
    async fn bind(&mut self, session: &str) -> u16 {
        self.channel += 1;
        let channel = self.channel;
        let bind = ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch: 1,
            target: RouteTarget::ManagementSurface {
                module_id: "broca".into(),
            },
            identity: SubcBindIdentity::new("runner", session),
            principal: Some(core()),
            consumer_capabilities: None,
            admission_facts: None,
            scope: Some(scope_stamp()),
            role_versions: None,
            call_mode: None,
        };
        let reply = self.request(0, serde_json::to_value(bind).unwrap()).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "{}",
            String::from_utf8_lossy(&reply.body)
        );
        channel
    }

    /// Sends a first message to a new session, refused with `error`, and returns the error body.
    async fn refused_body(&mut self, session: &str, error: RunError, plan: bool) -> Vec<u8> {
        *self.executor.error.lock().unwrap() = Some(error);
        let channel = self.bind(session).await;
        let reply = self.send(channel, "turn-1", plan).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Error,
            "{session}: {}",
            String::from_utf8_lossy(&reply.body)
        );
        reply.body.to_vec()
    }

    /// Sends `send_id` on `channel` as Core sends it, with a fetch plan when `plan` is set.
    async fn send(&mut self, channel: u16, send_id: &str, plan: bool) -> Frame {
        self.send_with(channel, send_id, plan, json!({})).await
    }

    /// [`Self::send`] with `extra`'s members added to the send's params.
    async fn send_with(&mut self, channel: u16, send_id: &str, plan: bool, extra: Value) -> Frame {
        let mut params = json!({
            "prompt": "hi",
            "send_id": send_id,
            "session_class": CONSULT,
            "model": {"provider": "google", "model": "antigravity-gemini-4-carbon", "variant": "high"},
        });
        if plan {
            // The plan's system-text items select the send's own model, as Core's plans do.
            let mut plan = super::plan_admission::vector("plans/broca-head-no-compaction.json");
            for item in plan["system_text_items"]
                .as_array_mut()
                .into_iter()
                .flatten()
            {
                if item["params"].get("model").is_some() {
                    item["params"]["model"] =
                        json!({"provider": "google", "id": "antigravity-gemini-4-carbon"});
                }
            }
            params["plan"] = plan;
        }
        for (key, value) in extra.as_object().into_iter().flatten() {
            params[key] = value.clone();
        }
        self.request(channel, json!({"method": "session.send", "params": params}))
            .await
    }
}

fn core() -> Principal {
    Principal::Reserved {
        module_id: "prefrontal-core".into(),
    }
}

fn scope_stamp() -> subc_protocol::scope::ScopeStamp {
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
    ScopeStamp::new(core(), "head-1", 1, ScopeKind::Head)
        .with_attributes(ScopeAttributes::new())
        .with_owner_authorized(true)
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn wire_send_waits_for_a_refused_creating_send_to_discard_its_session() {
    use broca_module::store_open::next_head_probe_for_test;
    use broca_records::session_storage::{session_storage_head, StorageClass};

    let mut rig = Rig::start("send-during-discard").await;
    let channel = rig.bind("closing").await;
    let key = rig
        .registry
        .resolve_session_address(
            &broca_protocol::BindIdentity::new("", "runner", "closing"),
            None,
            None,
        )
        .await
        .unwrap();
    let release = Arc::new(tokio::sync::Notify::new());
    *rig.executor.close_gate.lock().unwrap() = Some(release.clone());
    *rig.executor.error.lock().unwrap() = Some(RunError::Config("refuse before RunStart".into()));
    let refused = rig.send(channel, "turn-1", false).await;
    assert_eq!(refused.header.ty, FrameType::Error, "{refused:?}");
    assert!(String::from_utf8_lossy(&refused.body).contains("refuse before RunStart"));
    *rig.executor.error.lock().unwrap() = None;
    broca_test_support::wait_until("the refused send's actor is closing", || async {
        let slot = rig.registry.slot_state(&key);
        (slot == Some("closing"))
            .then_some(())
            .ok_or_else(|| format!("slot: {slot:?}"))
    })
    .await;

    let head = session_storage_head(
        &rig.dir,
        StorageClass::Ordinary,
        &broca_core::session_addr(&key),
    );
    assert!(head.is_file(), "the close hook holds up the discard");
    let registry = rig.registry.clone();
    // Windows can deny a metadata lookup while the old actor removes the address directory.
    next_head_probe_for_test(head.clone(), move || {
        if registry.slot_state(&key) == Some("closing") {
            Err(std::io::Error::from_raw_os_error(5))
        } else {
            assert!(!head.try_exists()?);
            Ok(false)
        }
    });
    // Let the framed request reach the server with the close still held. The paused clock
    // only advances once both sides are waiting, so a premature refusal arrives first.
    tokio::time::pause();
    let mut resend = Box::pin(rig.send(channel, "turn-2", false));
    let early = tokio::time::timeout(Duration::from_millis(1), &mut resend).await;
    tokio::time::resume();
    release.notify_one();
    let waited = early.is_err();
    let reply = match early {
        Ok(reply) => reply,
        Err(_) => resend.as_mut().await,
    };
    drop(resend);
    assert_eq!(
        reply.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&reply.body)
    );
    assert!(waited, "the wire reply did not wait for cleanup");
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["result"]["state"], "active", "{body}");
    assert!(rig.registry.stop_and_seal().await);
}

/// A resolution refusal and the exact body every way of sending it must be answered with.
struct Case {
    name: &'static str,
    error: RunError,
    body: &'static str,
}

/// Each refusal the module's resolution can return before a run starts, with the message its
/// source writes. Bodies differ only by code, message and detail, so every class shape appears.
fn cases() -> Vec<Case> {
    let variant = |model: &str, variant: &str, defined: &[&str], reason: &str| {
        RunError::VariantUnsupported(broca_core::run::VariantRefusal {
            model: model.into(),
            variant: variant.into(),
            defined: defined.iter().map(|name| (*name).to_owned()).collect(),
            reason: reason.into(),
        })
    };
    let config = |message: &str| RunError::Config(message.into());
    vec![
        // broca-catalog live.rs, apply_code_assist_variant: no catalog row for the model.
        Case {
            name: "variant_no_catalog_row",
            error: variant(
                "google/antigravity-gemini-4-carbon",
                "high",
                &[],
                "model 'google/antigravity-gemini-4-carbon' cannot use variant 'high': the \
                 catalog has no row for this model, so its variants cannot be known",
            ),
            body: r#"{"code":"variant_unsupported","message":"open failed: run resolution failed: model 'google/antigravity-gemini-4-carbon' cannot use variant 'high': the catalog has no row for this model, so its variants cannot be known","detail":{"class":"permanent","defined":[],"model":"google/antigravity-gemini-4-carbon","variant":"high"}}"#,
        },
        // broca-provider variant.rs, resolve_variant: the model's row does not define it.
        Case {
            name: "variant_not_defined",
            error: variant(
                "anthropic/claude-opus-5",
                "max",
                &["none", "low", "medium", "high"],
                "model 'anthropic/claude-opus-5' does not define variant 'max'; its variants \
                 are [none, low, medium, high]",
            ),
            body: r#"{"code":"variant_unsupported","message":"open failed: run resolution failed: model 'anthropic/claude-opus-5' does not define variant 'max'; its variants are [none, low, medium, high]","detail":{"class":"permanent","defined":["none","low","medium","high"],"model":"anthropic/claude-opus-5","variant":"max"}}"#,
        },
        // broca-catalog live.rs, apply_code_assist_variant: the route has no tier for it.
        Case {
            name: "variant_no_route_tier",
            error: variant(
                "google/antigravity-gemini-3.8-flash",
                "minimal",
                &["minimal", "low", "high"],
                "google/antigravity-gemini-3.8-flash cannot use reasoning variant minimal. Choose one of these variants and try again: low, high.",
            ),
            body: r#"{"code":"variant_unsupported","message":"open failed: run resolution failed: google/antigravity-gemini-3.8-flash cannot use reasoning variant minimal. Choose one of these variants and try again: low, high.","detail":{"class":"permanent","defined":["minimal","low","high"],"model":"google/antigravity-gemini-3.8-flash","variant":"minimal"}}"#,
        },
        // broca-catalog live.rs, resolve_provider: no served row for the model.
        Case {
            name: "model_no_catalog_row",
            error: RunError::ModelUnknown(broca_core::run::ModelUnknown {
                provider: "example-provider".into(),
                model: "missing-model".into(),
            }),
            body: r#"{"code":"model_unknown","message":"catalog has no served model 'example-provider/missing-model' (unknown provider/model, or the provider is pending — not yet catalog-served; pass a base_url to reach it as an openai-compatible endpoint)","detail":{"class":"permanent","model":"missing-model","provider":"example-provider"}}"#,
        },
        Case {
            name: "provider_not_signed_in",
            error: RunError::ProviderNotSignedIn(broca_core::run::ProviderNotSignedIn {
                provider: "example-gateway".into(),
                model: Some("example-model".into()),
            }),
            body: r#"{"code":"provider_not_signed_in","message":"there is no usable sign-in or key for the provider 'example-gateway'; sign in to it or add a key","detail":{"class":"permanent","model":"example-model","provider":"example-gateway"}}"#,
        },
        // broca-catalog live.rs, resolve_provider: the model was withdrawn upstream.
        Case {
            name: "model_withdrawn",
            error: config(
                "catalog model 'openai/gpt-4' was withdrawn upstream; choose a different model \
                 for this episode",
            ),
            body: r#"{"code":"open_failed","message":"open failed: run resolution failed: catalog model 'openai/gpt-4' was withdrawn upstream; choose a different model for this episode","detail":{"class":"permanent"}}"#,
        },
        // broca-catalog live.rs, refuse_non_chat_model: the row is not a chat model.
        Case {
            name: "model_not_chat",
            error: config(
                "catalog model 'cloudflare/@cf/cloudflare/clef' is a decision model (model.kind \
                 \"decision\"), not a chat model; session.send serves only chat models",
            ),
            body: r#"{"code":"open_failed","message":"open failed: run resolution failed: catalog model 'cloudflare/@cf/cloudflare/clef' is a decision model (model.kind \"decision\"), not a chat model; session.send serves only chat models","detail":{"class":"permanent"}}"#,
        },
        // broca-catalog live.rs, refuse_non_chat_model: the row is a model for live calls.
        Case {
            name: "model_for_live_calls",
            error: config(
                "catalog model 'openai/gpt-live-1.2' is a model for live calls (model.type \
                 \"realtime\"), not a chat model; session.send serves only chat models",
            ),
            body: r#"{"code":"open_failed","message":"open failed: run resolution failed: catalog model 'openai/gpt-live-1.2' is a model for live calls (model.type \"realtime\"), not a chat model; session.send serves only chat models","detail":{"class":"permanent"}}"#,
        },
        // broca-catalog runtime.rs, resolve_route: the row names no endpoint.
        Case {
            name: "route_no_endpoint",
            error: config("broca cannot reach acme/model-1 using its catalog entry. Retrying won't help."),
            body: r#"{"code":"open_failed","message":"open failed: run resolution failed: broca cannot reach acme/model-1 using its catalog entry. Retrying won't help.","detail":{"class":"permanent"}}"#,
        },
        // broca-catalog runtime.rs, resolve_route: the row's wire family is unknown.
        Case {
            name: "route_unknown_wire_family",
            error: config(
                "broca cannot reach acme/model-1 using its catalog entry. Retrying won't help.",
            ),
            body: r#"{"code":"open_failed","message":"open failed: run resolution failed: broca cannot reach acme/model-1 using its catalog entry. Retrying won't help.","detail":{"class":"permanent"}}"#,
        },
        Case {
            name: "provider_url_unresolved",
            error: RunError::ProviderUrlUnresolved(broca_core::run::ProviderUrlUnresolved {
                provider: "cloudflare-workers-ai".into(),
                placeholder: "${CLOUDFLARE_ACCOUNT_ID}".into(),
            }),
            body: r#"{"code":"provider_url_unresolved","message":"provider 'cloudflare-workers-ai' has an unresolved base URL placeholder '${CLOUDFLARE_ACCOUNT_ID}'","detail":{"class":"permanent","placeholder":"${CLOUDFLARE_ACCOUNT_ID}","provider":"cloudflare-workers-ai"}}"#,
        },
        // broca-catalog live.rs, resolve_provider: the model id names no provider.
        Case {
            name: "model_not_a_catalog_id",
            error: config(
                "model 'gemini-4-carbon' is not a catalog id: expected '<provider>/<model>' (e.g. \
                 anthropic/claude-opus-4-0), or pass a base_url to use an openai-compatible \
                 endpoint directly",
            ),
            body: r#"{"code":"open_failed","message":"open failed: run resolution failed: model 'gemini-4-carbon' is not a catalog id: expected '<provider>/<model>' (e.g. anthropic/claude-opus-4-0), or pass a base_url to use an openai-compatible endpoint directly","detail":{"class":"permanent"}}"#,
        },
        // broca-module-serve main.rs, media_profile: the catalog has not loaded yet.
        Case {
            name: "catalog_not_loaded",
            error: RunError::Transient(
                "model catalog unavailable: no in-memory fusiform catalog and no \
                 last-known-good catalog is configured"
                    .into(),
            ),
            body: r#"{"code":"transient","message":"transient admission failure: broca could not start a run for your message right now. Try again.","detail":{"class":"transient"}}"#,
        },
        // broca-module-serve main.rs, auth decision: a credential lookup that may succeed later.
        Case {
            name: "credential_lookup_unavailable",
            error: RunError::Transient("vault credential lookup timed out".into()),
            body: r#"{"code":"transient","message":"transient admission failure: broca could not start a run for your message right now. Try again.","detail":{"class":"transient"}}"#,
        },
        // broca-module-serve main.rs, account selection: the vault listing has not loaded.
        Case {
            name: "credentials_unavailable",
            error: RunError::CredentialsUnavailable,
            body: r#"{"code":"transient","message":"the vault credential listing has not loaded yet","detail":{"cause":"credentials_unavailable","class":"transient"}}"#,
        },
    ]
}

/// Every resolution refusal is answered with the same bytes on both storages, with and without a
/// fetch plan, and each body states its class.
#[tokio::test]
async fn each_resolution_refusal_has_one_body_on_every_path() {
    let samples = std::env::var_os("BROCA_RESOLUTION_REFUSAL_SAMPLES").map(PathBuf::from);
    if let Some(samples) = &samples {
        std::fs::create_dir_all(samples).unwrap();
    }
    let mut mismatches = Vec::new();
    {
        let storage = "new";
        let mut rig = Rig::start(storage).await;
        for case in cases() {
            for (plan_name, plan) in [("plain", false), ("plan", true)] {
                let session = format!("{}-{plan_name}", case.name);
                let body = rig.refused_body(&session, case.error.clone(), plan).await;
                if case.name == "catalog_not_loaded" {
                    let error: Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(error["code"], "transient");
                    assert_eq!(error["detail"]["class"], "transient");
                    let message = error["message"].as_str().unwrap();
                    assert!(!message.contains(['(', '{']) && !message.contains("::"));
                    assert!(!message.contains("in-memory fusiform catalog"));
                }
                if let Some(samples) = &samples {
                    std::fs::write(
                        samples.join(format!("{}.{storage}.{plan_name}.json", case.name)),
                        &body,
                    )
                    .unwrap();
                }
                if body != case.body.as_bytes() {
                    mismatches.push(format!(
                        "{} on {storage} storage, {plan_name}:\n  got  {}\n  want {}",
                        case.name,
                        String::from_utf8_lossy(&body),
                        case.body
                    ));
                }
            }
        }
        // Last, because a module that began stopping never serves again: every send is refused
        // before a session opens. The routes are bound first, as a drain finds them.
        let plain = rig.bind("module_stopping-plain").await;
        let planned = rig.bind("module_stopping-plan").await;
        rig.registry.begin_stop();
        for (plan_name, channel, plan) in [("plain", plain, false), ("plan", planned, true)] {
            let reply = rig.send(channel, "turn-1", plan).await;
            let name = format!("module_stopping.{storage}.{plan_name}.json");
            check_body(
                samples.as_deref(),
                &name,
                &reply,
                MODULE_STOPPING,
                &mut mismatches,
            );
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// The body of every request refused because the module is stopping, on the paths that open a
/// session or start its run.
const MODULE_STOPPING: &str = r#"{"code":"transient","message":"open failed: module is stopping","detail":{"cause":"module_stopping","class":"transient"}}"#;

/// Writes `reply`'s body to the sample folder as `name`, then notes it when it is not an error
/// frame carrying exactly `want`.
fn check_body(
    samples: Option<&std::path::Path>,
    name: &str,
    reply: &Frame,
    want: &str,
    mismatches: &mut Vec<String>,
) {
    if let Some(samples) = samples {
        std::fs::write(samples.join(name), &reply.body).unwrap();
    }
    if reply.header.ty != FrameType::Error || reply.body.as_slice() != want.as_bytes() {
        mismatches.push(format!(
            "{name}: {:?}\n  got  {}\n  want {want}",
            reply.header.ty,
            String::from_utf8_lossy(&reply.body)
        ));
    }
}

/// A keyed resend refused because the module is stopping did nothing: after the restart the same
/// send id is answered from the record with the original run, and the session holds that one run.
/// On both storages, sent as Core sends it (session class `consult`, a fetch plan, a scope).
#[tokio::test]
async fn a_keyed_resend_refused_while_stopping_is_answered_after_the_restart() {
    let samples = std::env::var_os("BROCA_RESOLUTION_REFUSAL_SAMPLES").map(PathBuf::from);
    if let Some(samples) = &samples {
        std::fs::create_dir_all(samples).unwrap();
    }
    let mut mismatches = Vec::new();
    {
        let storage = "new";
        let mut rig = Rig::start(&format!("resend-{storage}")).await;
        rig.remove_dir = false;
        let dir = rig.dir.clone();
        let channel = rig.bind("resend").await;
        let first = rig.send(channel, "turn-1", true).await;
        assert_eq!(
            first.header.ty,
            FrameType::Response,
            "{storage}: {}",
            String::from_utf8_lossy(&first.body)
        );
        let first: Value = serde_json::from_slice(&first.body).unwrap();
        let run_id = first["result"]["run_id"].as_str().unwrap().to_owned();
        let key = rig
            .registry
            .resolve_session_address(
                &broca_protocol::BindIdentity::new("", "runner", "resend"),
                None,
                None,
            )
            .await
            .unwrap();
        wait_until_finished(&rig, &key, &run_id).await;

        rig.registry.begin_stop();
        let resent = rig.send(channel, "turn-1", true).await;
        let name = format!("module_stopping_resend.{storage}.plan.json");
        check_body(
            samples.as_deref(),
            &name,
            &resent,
            MODULE_STOPPING,
            &mut mismatches,
        );
        // Another operation on the session is refused with the same body.
        let cancel = rig
            .request(
                channel,
                json!({"method": "run.cancel", "params": {"run_id": run_id}}),
            )
            .await;
        let name = format!("module_stopping.{storage}.cancel.json");
        check_body(
            samples.as_deref(),
            &name,
            &cancel,
            MODULE_STOPPING,
            &mut mismatches,
        );
        assert!(
            rig.registry.stop_and_seal().await,
            "{storage}: the stop is clean"
        );
        drop(rig);

        let mut rig = Rig::open(dir).await;
        let channel = rig.bind("resend").await;
        let again = rig.send(channel, "turn-1", true).await;
        assert_eq!(
            again.header.ty,
            FrameType::Response,
            "{storage}: {}",
            String::from_utf8_lossy(&again.body)
        );
        let again: Value = serde_json::from_slice(&again.body).unwrap();
        assert_eq!(
            again["result"]["run_id"], run_id,
            "{storage}: the resend is answered with the original run: {again}"
        );
        assert_eq!(
            run_starts(&rig, &key).await,
            1,
            "{storage}: the session holds one run for the send id"
        );
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// Waits until the session's run `run_id` has ended.
async fn wait_until_finished(rig: &Rig, key: &broca_protocol::BindIdentity, run_id: &str) {
    use broca_module::serve::{ServeHandler, SessionReadRequest};
    broca_test_support::wait_until("the first send's run ends", || async {
        let read = rig
            .registry
            .read(SessionReadRequest::new(key.clone(), None, Some(1)))
            .await
            .map_err(|error| error.to_string())?;
        if read.lineage_state.last_run_id.as_deref() == Some(run_id)
            && read.lineage_state.state != "active"
        {
            Ok(())
        } else {
            Err(format!("{:?}", read.lineage_state))
        }
    })
    .await;
}

/// How many runs the session holds: the distinct runs its messages are attributed to.
async fn run_starts(rig: &Rig, key: &broca_protocol::BindIdentity) -> usize {
    use broca_module::serve::{ServeHandler, SessionReadRequest};
    let read = rig
        .registry
        .read(SessionReadRequest::new(key.clone(), None, None))
        .await
        .expect("the session reads");
    read.messages
        .iter()
        .filter_map(|message| message.run.as_ref().map(|run| run.run_id.clone()))
        .collect::<std::collections::BTreeSet<_>>()
        .len()
}

/// A provider that waits for `hold` before answering its step, so a run in the session store stays
/// running after its start.
struct Gated {
    inner: broca_core::provider::StubProvider,
    hold: Option<Arc<tokio::sync::Notify>>,
}

#[async_trait]
impl broca_core::provider::Provider for Gated {
    async fn step(
        &self,
        step_id: broca_protocol::StepId,
        opts: &broca_protocol::CallOptions,
    ) -> mpsc::Receiver<broca_protocol::NormalizedEvent> {
        if let Some(hold) = &self.hold {
            hold.notified().await;
        }
        self.inner.step(step_id, opts).await
    }
}

/// The refusal the module's executor returns when routing answers `route.account_for` with the
/// error reply `body`, read through broca's own conversion of that reply.
fn routing_refusal(body: Value) -> RunError {
    match broca_module_serve::account_routing::classify_account_for_reply(Err(serde_json::to_vec(
        &body,
    )
    .unwrap()))
    {
        broca_module_serve::account_routing::AccountForOutcome::Refused(refusal) => {
            RunError::AccountSelectionRefused(refusal)
        }
        _ => panic!("routing body {body} is not a refusal"),
    }
}

/// A routing refusal, the outer code it must reach the caller with, and the whole body.
struct AccountCase {
    name: &'static str,
    routing: Value,
    body: &'static str,
}

fn account_cases() -> Vec<AccountCase> {
    vec![
        // Transient, an account limit: callers wait.
        AccountCase {
            name: "pool_exhausted",
            routing: json!({"code": "account_pool_exhausted", "message": "exhausted",
                "detail": {"retry_after_s": 120, "accounts": ["acct1", "acct2"]}}),
            body: r#"{"code":"account_limit_exhausted","message":"the routing module refused to choose a provider account for this send (account_pool_exhausted); retry after 120 s","detail":{"routing_code":"account_pool_exhausted","class":"transient","retry_after_s":120,"retry_after_secs":120.0,"provider_code":"account_limit_exhausted","routing_detail":{"accounts":["acct1","acct2"],"retry_after_s":120}}}"#,
        },
        // Transient, not an account limit: callers may retry.
        AccountCase {
            name: "selection_unavailable",
            routing: json!({"code": "account_selection_unavailable", "message": "unavailable",
                "detail": {"retry_after_s": 30}}),
            body: r#"{"code":"account_selection_refused","message":"the routing module refused to choose a provider account for this send (account_selection_unavailable); retry after 30 s","detail":{"routing_code":"account_selection_unavailable","class":"transient","retry_after_s":30,"retry_after_secs":30.0,"routing_detail":{"retry_after_s":30}}}"#,
        },
        // Permanent: waiting can't change it.
        AccountCase {
            name: "not_authorized",
            routing: json!({"code": "account_not_authorized", "message": "excluded",
                "detail": {"account": "acct2"}}),
            body: r#"{"code":"account_selection_final","message":"the routing module refused to choose a provider account for this send (account_not_authorized)","detail":{"routing_code":"account_not_authorized","class":"permanent","routing_detail":{"account":"acct2"}}}"#,
        },
        // A code broca does not know is final until broca learns it, even with a wait.
        AccountCase {
            name: "unknown_code",
            routing: json!({"code": "route_state_unavailable", "message": "new",
                "detail": {"retry_after_s": 60}}),
            body: r#"{"code":"account_selection_final","message":"the routing module refused to choose a provider account for this send (route_state_unavailable); retry after 60 s","detail":{"routing_code":"route_state_unavailable","class":"permanent","retry_after_s":60,"retry_after_secs":60.0,"routing_detail":{"retry_after_s":60}}}"#,
        },
    ]
}

/// A routing refusal's outer code says whether to wait, on both storages and with or without a
/// fetch plan: a wait code for a transient class, `account_selection_final` for a permanent one.
#[tokio::test]
async fn account_selection_refusals_say_by_their_code_whether_to_wait() {
    let samples = std::env::var_os("BROCA_ACCOUNT_WAIT_SAMPLES").map(PathBuf::from);
    if let Some(samples) = &samples {
        std::fs::create_dir_all(samples).unwrap();
    }
    let mut mismatches = Vec::new();
    {
        let storage = "new";
        let mut rig = Rig::start(&format!("account-{storage}")).await;
        for case in account_cases() {
            for (plan_name, plan) in [("plain", false), ("plan", true)] {
                let channel = rig.bind(&format!("{}-{plan_name}", case.name)).await;
                *rig.executor.error.lock().unwrap() = Some(routing_refusal(case.routing.clone()));
                let reply = rig.send(channel, "turn-1", plan).await;
                let name = format!("{}.{storage}.{plan_name}.json", case.name);
                check_body(
                    samples.as_deref(),
                    &name,
                    &reply,
                    case.body,
                    &mut mismatches,
                );
            }
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// The time to ask routing again is not the time the provider refills an account.
/// A capacity wait, by contrast, must keep its absolute deadline.
#[tokio::test]
async fn direct_quota_refusals_do_not_report_a_routing_probe_as_a_provider_reset() {
    let mut rig = Rig::start("direct-recheck").await;
    let mut mismatches = Vec::new();
    for (name, code, reason, timed_capacity) in [
        ("capacity", "no_route", Some("concurrency_full"), true),
        ("pool", "account_pool_exhausted", None, false),
        ("hold", "account_hold", None, false),
        ("quota", "no_route", Some("quota_or_cooldown"), false),
        ("blocked", "no_route", Some("accounts_blocked"), false),
        ("pinned", "pin_unavailable", Some("quota_exhausted"), false),
    ] {
        for (plan, delay) in [(false, false), (true, false), (false, true), (true, true)] {
            let session = format!("{name}-{plan}-{delay}");
            let mut routing_detail = json!({});
            if delay {
                routing_detail["retry_after_s"] = json!(180);
            }
            let ends = if code == "account_hold" {
                "until_ms"
            } else {
                "reset_at_ms"
            };
            let deadline = 4_102_444_800_000u64;
            routing_detail[ends] = json!(deadline);
            if let Some(reason) = reason {
                routing_detail["reason"] = json!(reason);
            }
            let now_ms = || {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64
            };
            let before = now_ms();
            let refusal =
                routing_refusal(json!({"code":code,"message":"wait","detail":routing_detail}));
            let after = now_ms();
            let RunError::AccountSelectionRefused(source) = &refusal else {
                unreachable!()
            };
            let seconds = source.retry_after_s.unwrap();
            assert!(seconds > 0);
            assert!((deadline.saturating_sub(after).div_ceil(1000)
                ..=deadline.saturating_sub(before).div_ceil(1000))
                .contains(&seconds));
            let bytes = rig.refused_body(&session, refusal, plan).await;
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            let detail = &body["detail"];
            assert_eq!(detail["routing_code"], code);
            assert_eq!(detail["retry_after_s"], seconds);
            assert_eq!(detail["retry_after_secs"], seconds as f64);
            assert_eq!(detail["routing_detail"], routing_detail);
            if detail.get("resets_at_ms") != timed_capacity.then(|| json!(deadline)).as_ref() {
                mismatches.push((session, detail.clone()));
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:?}");
}

/// A send queued behind a running run and refused at its own admission ends with its run's
/// `error.provider_code` from the same mapping as a direct send's refusal code, with its class and
/// retry hint: `account_limit_exhausted` for an exhausted pool, `account_selection_refused` for
/// another transient code, `account_selection_final` for a permanent one. A quota recheck time is
/// kept in the routing detail, not served as the provider's reset. A send whose refusal passes
/// by itself, such as `account_selection_unavailable`, stays queued and is no case here.
#[tokio::test]
async fn a_queued_send_refused_by_routing_ends_with_the_refusal_code() {
    let samples = std::env::var_os("BROCA_ACCOUNT_WAIT_SAMPLES").map(PathBuf::from);
    if let Some(samples) = &samples {
        std::fs::create_dir_all(samples).unwrap();
    }
    let cases = [
        (
            json!({"code": "account_pool_exhausted", "message": "exhausted",
                "detail": {"reset_at_ms": 4_102_444_800_000u64,
                    "retry_after_s": 180, "accounts": ["acct1", "acct2"]}}),
            "account_limit_exhausted",
            "transient",
        ),
        (
            json!({"code": "pin_unavailable", "message": "pinned account over quota",
                "detail": {"reason": "quota_exhausted", "reset_at_ms": 4_102_444_800_000u64}}),
            "account_selection_final",
            "permanent",
        ),
        (
            json!({"code": "store_error", "message": "store failed",
                "detail": {"retry_after_s": 30}}),
            "account_selection_refused",
            "transient",
        ),
        (
            json!({"code": "account_not_authorized", "message": "excluded",
                "detail": {"account": "acct2"}}),
            "account_selection_final",
            "permanent",
        ),
    ];
    let now_ms = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    };
    let mut unexpected_resets = Vec::new();
    {
        let storage = "new";
        let mut rig = Rig::start(&format!("account-queued-{storage}")).await;
        for (routing, provider_code, class) in cases {
            let name = routing["code"].as_str().unwrap();
            let channel = rig.bind(&format!("queued-{name}")).await;
            let hold = Arc::new(tokio::sync::Notify::new());
            *rig.executor.error.lock().unwrap() = None;
            *rig.executor.hold.lock().unwrap() = Some(hold.clone());
            let first = rig.send(channel, "turn-1", true).await;
            assert_eq!(
                first.header.ty,
                FrameType::Response,
                "{}",
                String::from_utf8_lossy(&first.body)
            );
            *rig.executor.hold.lock().unwrap() = None;
            let before = now_ms();
            let refusal = routing_refusal(routing.clone());
            let after = now_ms();
            *rig.executor.error.lock().unwrap() = Some(refusal);
            let queued_reply = rig.send(channel, "turn-2", true).await;
            let queued: Value = serde_json::from_slice(&queued_reply.body).unwrap();
            assert_eq!(queued["result"]["state"], "pending", "{queued}");
            let submission = queued["result"]["submission_id"]
                .as_str()
                .unwrap()
                .to_owned();
            let run_id = submission
                .strip_prefix("sub-")
                .unwrap_or(&submission)
                .to_owned();
            hold.notify_one();
            let status = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
                loop {
                    let reply = rig
                        .request(
                            channel,
                            json!({"method": "session.send_status",
                                "params": {"send_id": "turn-2"}}),
                        )
                        .await;
                    let body: Value = serde_json::from_slice(&reply.body).unwrap();
                    if body["result"]["state"] != "pending" {
                        break reply.body.to_vec();
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the queued send ends");
            let run = rig
                .request(
                    channel,
                    json!({"method": "run.status", "params": {"run_id": run_id}}),
                )
                .await;
            if let Some(samples) = &samples {
                let sample_name = if name == "pin_unavailable" {
                    name
                } else {
                    provider_code
                };
                let prefix = format!("5_queued_{sample_name}.{storage}");
                for (part, body) in [
                    ("session_send", &queued_reply.body[..]),
                    ("session_send_status", &status[..]),
                    ("run_status", &run.body[..]),
                ] {
                    std::fs::write(samples.join(format!("{prefix}.{part}.json")), body).unwrap();
                }
            }
            let status: Value = serde_json::from_slice(&status).unwrap();
            assert_eq!(status["result"]["reason"], "error", "{status}");
            let run: Value = serde_json::from_slice(&run.body).unwrap();
            let error = &run["result"]["error"];
            assert_eq!(error["provider_code"], provider_code, "{name}: {run}");
            assert_eq!(error["class"], class, "{name}: {run}");
            assert_eq!(
                error["detail"]["routing_detail"], routing["detail"],
                "{name}: {run}"
            );
            if let Some(recheck) = routing["detail"]["reset_at_ms"].as_u64() {
                let lower = recheck.saturating_sub(after).div_ceil(1000) as f64;
                let upper = recheck.saturating_sub(before).div_ceil(1000) as f64;
                let delay = error["retry_after_secs"].as_f64().unwrap();
                assert!((lower..=upper).contains(&delay), "{name}: {run}");
            } else {
                assert_eq!(
                    error["retry_after_secs"].as_f64(),
                    routing["detail"]["retry_after_s"].as_f64(),
                    "{name}: {run}"
                );
            }
            if let Some(reset) = error.get("resets_at_ms") {
                unexpected_resets.push(format!("{name} reported a provider reset of {reset}"));
            }
        }
    }
    assert!(
        unexpected_resets.is_empty(),
        "{}",
        unexpected_resets.join("\n")
    );
}

/// An ordered send (`["steer", "idle_start"]`, as prefrontal sends to a head) on an idle session
/// starts its run as it is admitted. When routing has no account left for that run, the send is
/// already queued durably, so the sender hears `pending` with its submission id, not an error. The
/// send then ends with the refusal: `session.send_status` answers it finished with reason `error`,
/// and `run.status` for its run carries the whole transient `account_limit_exhausted` error. Nothing
/// reaches the transcript, so the sender must read the end to know the message was not delivered.
/// (A refusal that passes, as when routing doesn't answer, leaves the send queued instead.)
#[tokio::test]
async fn an_ordered_send_refused_at_its_own_start_is_pending_then_ends_with_the_refusal() {
    let samples = std::env::var_os("BROCA_ORDERED_REFUSAL_SAMPLES").map(PathBuf::from);
    if let Some(samples) = &samples {
        std::fs::create_dir_all(samples).unwrap();
    }
    let mut rig = Rig::start("ordered-refused").await;
    let channel = rig.bind("ordered-refused").await;
    let first = rig.send(channel, "turn-1", true).await;
    assert_eq!(
        first.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&first.body)
    );
    *rig.executor.error.lock().unwrap() = Some(RunError::AccountSelectionRefused(
        broca_core::AccountSelectionRefusal {
            routing_code: "account_pool_exhausted".into(),
            retry_after_s: Some(60),
            resets_at_ms: None,
            routing_detail: None,
            decision_id: None,
            class: broca_protocol::ErrorClass::Transient,
        },
    ));
    let sent = rig
        .send_with(
            channel,
            "inbox-send-1",
            true,
            json!({"delivery": ["steer", "idle_start"]}),
        )
        .await;
    assert_eq!(
        sent.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&sent.body)
    );
    let reply: Value = serde_json::from_slice(&sent.body).unwrap();
    assert_eq!(reply["result"]["state"], "pending", "{reply}");
    let status = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        loop {
            let reply = rig
                .request(
                    channel,
                    json!({"method": "session.send_status",
                        "params": {"send_id": "inbox-send-1"}}),
                )
                .await;
            let body: Value = serde_json::from_slice(&reply.body).unwrap();
            if body["result"]["state"] != "pending" {
                break reply.body.to_vec();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the ordered send ends");
    let ended: Value = serde_json::from_slice(&status).unwrap();
    assert_eq!(ended["result"]["state"], "finished", "{ended}");
    assert_eq!(ended["result"]["reason"], "error", "{ended}");
    let run_id = ended["result"]["run_id"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| {
            let submission = reply["result"]["submission_id"].as_str().unwrap();
            submission
                .strip_prefix("sub-")
                .unwrap_or(submission)
                .to_owned()
        });
    let run = rig
        .request(
            channel,
            json!({"method": "run.status", "params": {"run_id": run_id}}),
        )
        .await;
    if let Some(samples) = &samples {
        for (part, body) in [
            ("1.session_send", &sent.body[..]),
            ("2.session_send_status", &status[..]),
            ("4.run_status", &run.body[..]),
        ] {
            std::fs::write(samples.join(format!("{part}.json")), body).unwrap();
        }
    }
    let run: Value = serde_json::from_slice(&run.body).unwrap();
    let error = &run["result"]["error"];
    assert_eq!(run["result"]["state"], "error", "{run}");
    assert_eq!(error["provider_code"], "account_limit_exhausted", "{run}");
    assert_eq!(error["class"], "transient", "{run}");
}
