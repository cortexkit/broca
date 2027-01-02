/// Holds every media read until it is released, and answers or refuses the rest at once. The
/// module's keys have come while `keys` has a permit.
struct HeldMedia {
    release: tokio::sync::Semaphore,
    keys: tokio::sync::Semaphore,
    waits_for_keys: tokio::sync::Notify,
    asked_for_access: std::sync::atomic::AtomicBool,
}

impl HeldMedia {
    fn with_keys(keys: usize) -> Arc<Self> {
        Arc::new(Self {
            release: tokio::sync::Semaphore::new(0),
            keys: tokio::sync::Semaphore::new(keys),
            waits_for_keys: tokio::sync::Notify::new(),
            asked_for_access: std::sync::atomic::AtomicBool::new(false),
        })
    }
}

#[async_trait::async_trait]
impl ServeHandler for HeldMedia {
    async fn first_keys_for(&self, _: &BrocaBindIdentity) {
        self.waits_for_keys.notify_one();
        drop(self.keys.acquire().await);
    }
    async fn authorize_session_read(
        &self,
        _: &BrocaBindIdentity,
        _: &broca_module::reader_admission::ReadAccess,
    ) -> Result<(), ServeError> {
        self.asked_for_access.store(true, Ordering::SeqCst);
        Ok(())
    }
    async fn authorize_session_send(
        &self,
        _: &BrocaBindIdentity,
        _: Option<&broca_protocol::BindPrincipal>,
    ) -> Result<(), ServeError> {
        Ok(())
    }
    async fn media_read(
        &self,
        _: &BrocaBindIdentity,
        _: serde_json::Value,
    ) -> Result<serde_json::Value, ServeError> {
        let _released = self.release.acquire().await.unwrap();
        Ok(serde_json::json!({"held": true}))
    }
    async fn send(&self, _: SendRequest) -> Result<SendResponse, ServeError> {
        unreachable!("the malformed send is refused first")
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

/// A session's requests take their turn in arrival order, but a media read, which may search the
/// whole history, gives its turn back: a head and a send of the same session that arrive after it
/// are answered while it is still under way. The handler refuses both, which shows the same: a
/// request is refused only once its turn has come.
#[tokio::test]
async fn a_head_and_a_send_are_answered_while_a_media_read_of_the_session_runs() {
    let handler = HeldMedia::with_keys(1);
    let (mut daemon, mut written, serve) = bound_frame_loop(handler.clone(), "media-turn").await;
    let requests = [
        serde_json::json!({"method": "session.media_read",
            "params": {"sha256": "a", "offset": 0, "length": 0}}),
        serde_json::json!({"method": "session.head", "params": {}}),
        serde_json::json!({"method": "session.send", "params": {"unknown": true}}),
    ];
    for (corr, request) in (21..).zip(&requests) {
        let body = serde_json::to_vec(request).unwrap();
        let frame = Frame::build(FrameType::Request, control_flags(), 7, 1, corr, body).unwrap();
        write_frame(&mut daemon, &frame).await.unwrap();
    }
    for corr in [22, 23] {
        let reply = broca_test_support::wait_for(
            "a request behind a media read is answered",
            next_written(&mut written),
            String::new,
        )
        .await;
        assert_eq!(reply.header.corr, corr);
    }
    handler.release.add_permits(1);
    let reply = next_written(&mut written).await;
    assert_eq!(
        (reply.header.ty, reply.header.corr),
        (FrameType::Response, 21)
    );
    drop(daemon);
    serve.await.unwrap().unwrap();
}

/// Right after the module's start a request waits for the keys before anything looks at its
/// session, because who may ask is stored in the session, too.
#[tokio::test]
async fn a_request_waits_for_the_first_keys_before_its_session_is_read() {
    let handler = HeldMedia::with_keys(0);
    let (mut daemon, mut written, serve) = bound_frame_loop(handler.clone(), "first-keys").await;
    let body = serde_json::to_vec(&serde_json::json!({"method": "session.head", "params": {}}));
    let frame = Frame::build(
        FrameType::Request,
        control_flags(),
        7,
        1,
        21,
        body.unwrap(),
    );
    write_frame(&mut daemon, &frame.unwrap()).await.unwrap();
    handler.waits_for_keys.notified().await;
    assert!(!handler.asked_for_access.load(Ordering::SeqCst));
    handler.keys.add_permits(1);
    let reply = next_written(&mut written).await;
    assert_eq!(reply.header.corr, 21);
    assert!(handler.asked_for_access.load(Ordering::SeqCst));
    drop(daemon);
    serve.await.unwrap().unwrap();
}
