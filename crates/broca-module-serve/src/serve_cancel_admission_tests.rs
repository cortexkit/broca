#[derive(Default)]
struct CancelAdmissionProbe {
    unreadable: bool,
    pending_release: bool,
    /// Whether the check of a move fails for the moment.
    move_unreadable: bool,
    /// Whether a request to stop everything has its turn on record.
    recorded: bool,
    migration_live: bool,
    migration_reads: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl ServeHandler for CancelAdmissionProbe {
    async fn authorize_session_owner(
        &self,
        _: &BrocaBindIdentity,
        principal: Option<&broca_protocol::BindPrincipal>,
        scope: &broca_protocol::SendScope,
    ) -> Result<(), ServeError> {
        if self.unreadable {
            return Err(ServeError::Open(
                "ownership history is unreadable".into(),
                None,
            ));
        }
        let ownership = broca_core::SessionOwnershipV1 {
            episodes: 1,
            first_principal: Some(broca_protocol::BindPrincipal::Reserved {
                module_id: "owner".into(),
            }),
            ..Default::default()
        };
        broca_core::scope_admission::decide_owner_access(&ownership, principal, scope)
            .map_err(ServeError::ScopeRefused)
    }
    async fn check_migration(&self, _: &BrocaBindIdentity, _: bool) -> Result<(), ServeError> {
        self.migration_reads.fetch_add(1, Ordering::SeqCst);
        if self.migration_live {
            Ok(())
        } else if self.move_unreadable {
            Err(ServeError::Transient("the fence is unreadable".into()))
        } else if self.pending_release {
            Err(ServeError::SessionMoving {
                cut_id: "cut-a".into(),
            })
        } else {
            Err(ServeError::SessionMoved {
                holder: Some("0123456789abcdef0123456789abcdef".into()),
            })
        }
    }
    async fn refuse_stop_all(
        &self,
        _: &BrocaBindIdentity,
        request_id: &str,
        error: ServeError,
    ) -> broca_module::stop_all::StopAllError {
        assert_eq!(request_id, "stop");
        if self.recorded {
            broca_module::stop_all::StopAllError::Serve(error)
        } else {
            broca_module::stop_all::refuse_unrecorded(error)
        }
    }
    async fn send(&self, _: SendRequest) -> Result<SendResponse, ServeError> {
        unreachable!()
    }
    async fn retract(
        &self,
        _: &BrocaBindIdentity,
        _: broca_protocol::SubmissionId,
    ) -> Result<RetractResponse, ServeError> {
        unreachable!()
    }
    async fn subscribe(
        &self,
        _: &BrocaBindIdentity,
        _: SubscribeFrom,
        _: mpsc::Sender<Delivery>,
    ) -> Result<(), ServeError> {
        unreachable!()
    }
    async fn read(&self, _: SessionReadRequest) -> Result<SessionReadResponse, ServeError> {
        unreachable!()
    }
    async fn cancel(
        &self,
        _: &BrocaBindIdentity,
        _: broca_protocol::RunId,
    ) -> Result<CancelResponse, ServeError> {
        unreachable!()
    }
    async fn status(&self, _: &BrocaBindIdentity) -> Result<StatusResponse, ServeError> {
        unreachable!()
    }
    async fn run_status(
        &self,
        _: &BrocaBindIdentity,
        _: broca_protocol::RunId,
    ) -> Result<RunStatusResponse, ServeError> {
        unreachable!()
    }
}

async fn cancel_admission_probe(
    unreadable: bool,
    pending_release: bool,
    owner: bool,
) -> (serde_json::Value, usize) {
    let probe = CancelAdmissionProbe {
        unreadable,
        pending_release,
        ..Default::default()
    };
    let request = serde_json::json!({"method":"run.cancel","params":{"unknown":true}});
    admission_probe(probe, owner, request).await
}

/// How the serve layer answers `request`, which its checks refuse, and how often it asked whether the
/// chat is moving.
async fn admission_probe(
    probe: CancelAdmissionProbe,
    owner: bool,
    request: serde_json::Value,
) -> (serde_json::Value, usize) {
    let handler = Arc::new(probe);
    let (mut daemon, mut written, serve) =
        bound_frame_loop(handler.clone(), "cancel-admission").await;
    let bind = ModuleControlRequest::RouteBind {
        route_channel: 7,
        epoch: 2,
        target: subc_protocol::RouteTarget::ManagementSurface {
            module_id: "broca".into(),
        },
        identity: SubcBindIdentity::new("runner", "cancel-admission"),
        principal: Some(subc_protocol::Principal::Reserved {
            module_id: if owner { "owner" } else { "outsider" }.into(),
        }),
        consumer_capabilities: None,
        admission_facts: None,
        scope: None,
        role_versions: None,
        call_mode: None,
    };
    write_frame(
        &mut daemon,
        &Frame::build(
            FrameType::Request,
            control_flags(),
            0,
            0,
            20,
            serde_json::to_vec(&bind).unwrap(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        next_written(&mut written).await.header.ty,
        FrameType::Response
    );
    write_frame(
        &mut daemon,
        &Frame::build(
            FrameType::Request,
            control_flags(),
            7,
            2,
            21,
            serde_json::to_vec(&request).unwrap(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let reply = next_written(&mut written).await;
    assert_eq!((reply.header.ty, reply.header.corr), (FrameType::Error, 21));
    let body = serde_json::from_slice(&reply.body).unwrap();
    let reads = handler.migration_reads.load(Ordering::SeqCst);
    drop(daemon);
    serve.await.unwrap().unwrap();
    (body, reads)
}

#[tokio::test]
async fn cancel_unauthorized_precedes_migration_and_invalid_params() {
    for pending_release in [false, true] {
        let (body, reads) = cancel_admission_probe(false, pending_release, false).await;
        assert_eq!(body["code"], "scope_owner_mismatch", "{body}");
        assert_eq!(
            reads, 0,
            "an unauthorized caller must not reach the migration gate"
        );
    }
}

#[tokio::test]
async fn cancel_unreadable_ownership_precedes_migration_for_owner_and_non_owner() {
    for owner in [false, true] {
        for pending_release in [false, true] {
            let (body, reads) = cancel_admission_probe(true, pending_release, owner).await;
            assert_eq!(body["code"], "open_failed", "{body}");
            assert_eq!(
                reads, 0,
                "unreadable ownership must fail before the migration gate"
            );
        }
    }
}

#[tokio::test]
async fn cancel_authorized_owner_retains_moved_and_moving_fences() {
    for pending_release in [false, true] {
        let (body, reads) = cancel_admission_probe(false, pending_release, true).await;
        assert_eq!(
            body["code"],
            if pending_release {
                "session_moving"
            } else {
                "session_held_elsewhere"
            },
            "{body}"
        );
        assert_eq!(reads, 1);
    }
}

#[tokio::test]
async fn run_cancel_rejects_malformed_reason_by_field() {
    use serde_json::json;
    for reason in [
        json!(null),
        json!(false),
        json!(1),
        json!(""),
        json!("Not-Snake"),
    ] {
        let probe = CancelAdmissionProbe {
            migration_live: true,
            ..Default::default()
        };
        let request = json!({"method":"run.cancel","params":{"run_id":"r1", "reason":reason}});
        let (body, reads) = admission_probe(probe, true, request).await;
        assert_eq!(body["code"], "invalid_params", "{body}");
        assert_eq!(body["detail"]["field"], "reason", "{body}");
        assert_eq!(reads, 1);
    }
}

fn stop_everything(request_id: &str) -> serde_json::Value {
    serde_json::json!({"method": "session.stop_all", "params": {"request_id": request_id}})
}

/// Either check before the handler can fail for the moment. The caller is told to send its request
/// again only when the request's turn is on record.
#[tokio::test]
async fn stop_all_refused_before_its_handler_invites_a_repeat_only_for_a_recorded_turn() {
    for (unreadable, code, reads) in [(true, "open_failed", 0), (false, "transient", 1)] {
        for recorded in [false, true] {
            let probe = CancelAdmissionProbe {
                unreadable,
                move_unreadable: true,
                recorded,
                ..Default::default()
            };
            let (body, asked) = admission_probe(probe, true, stop_everything("stop")).await;
            assert_eq!(asked, reads, "the checks keep their order");
            if recorded {
                assert_eq!(body["code"], code, "{body}");
            } else {
                assert_eq!(body["code"], "stop_all_superseded", "{body}");
                assert_eq!(body["detail"]["class"], "permanent", "{body}");
            }
        }
    }
}

#[tokio::test]
async fn stop_all_keeps_the_certain_refusals_of_the_checks() {
    for (pending_release, owner, code) in [
        (true, false, "scope_owner_mismatch"),
        (true, true, "session_moving"),
        (false, true, "session_held_elsewhere"),
    ] {
        let probe = CancelAdmissionProbe {
            pending_release,
            ..Default::default()
        };
        let (body, _) = admission_probe(probe, owner, stop_everything("stop")).await;
        assert_eq!(body["code"], code, "{body}");
    }
}
