use broca_core::media_store::{MediaBytes, MediaReadError};
use broca_protocol::request::CallOptions;
use broca_session_store::keys::Cipher;

use super::super::reader::probes::{Fault, Probe, Read};
use super::super::{locked, Fallback, ObjectLookup, Projection, StoreMediaBytes};
use super::*;

struct Fixture {
    probe: &'static Probe,
    store: Store,
    key: DeploymentKey,
}

impl Fixture {
    async fn new(cipher: Cipher) -> Self {
        let probe: &'static Probe = Box::leak(Box::default());
        let key = deployment().creating(cipher);
        let session = crate::chat_start::create(&probe.backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        let store = Self::over(probe, session).await;
        Self { probe, store, key }
    }

    async fn over(probe: &'static Probe, mut session: Session<&'static MemoryBackend>) -> Store {
        let mut parts = MemoryParts::default();
        let config = parts
            .put(PartKind::RenderConfig, &image_render_config())
            .unwrap();
        let mut index = SessionIndex::new(&session, Some(probe));
        index.open(&mut session, &parts).await;
        Store {
            backend: &probe.backend,
            session,
            index,
            parts,
            config,
            tool_media: Default::default(),
        }
    }

    async fn reopened(self) -> Self {
        self.store.session.close().await.unwrap();
        self.probe.take();
        self.probe.backend.trace_object_reads();
        let session = Session::load(&self.probe.backend, addr(), &triple(), &self.key)
            .await
            .unwrap();
        let store = Self::over(self.probe, session).await;
        assert!(store.index.ready());
        assert!(
            self.probe
                .backend
                .take_object_read_trace()
                .iter()
                .all(|read| !read.name.contains("-media-")),
            "open must not read media objects"
        );
        self.probe.take();
        Self { store, ..self }
    }

    async fn photo(&mut self, run: &str, n: u32) -> (String, String) {
        let names = self.media_names();
        let mid = self.store.run(run, photo(run, n), Some(n)).await;
        (mid, self.new_name(&names))
    }

    async fn text(&mut self, run: &str) -> String {
        self.store.run(run, said(run), None).await
    }

    async fn cut_at(&mut self, run: &str) {
        let cut = self
            .store
            .session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .find_map(|(seq, record)| {
                matches!(record, Record::Input(input) if input.run_id == run).then_some(seq)
            })
            .unwrap();
        self.store.session.seal(Some(cut), 1_000).await.unwrap();
        self.store
            .index
            .absorb(&mut self.store.session, &self.store.parts);
    }

    fn media_names(&self) -> Vec<String> {
        self.store
            .backend
            .object_names(&addr())
            .into_iter()
            .filter(|name| name.contains("-media-"))
            .collect()
    }

    fn new_name(&self, before: &[String]) -> String {
        let new: Vec<_> = self
            .media_names()
            .into_iter()
            .filter(|name| !before.contains(name))
            .collect();
        assert_eq!(new.len(), 1, "one newly stored copy");
        new.into_iter().next().unwrap()
    }

    async fn remove(&self, name: &str) {
        self.store
            .backend
            .delete_object(&addr(), name, self.store.session.head_version())
            .await
            .unwrap();
    }

    async fn damage(&self, name: &str) {
        let mut object = self
            .store
            .backend
            .get_object(&addr(), name)
            .await
            .unwrap()
            .unwrap();
        object[0] ^= 0x80;
        self.store.backend.set_object(&addr(), name, object);
    }

    fn opts(&self) -> CallOptions {
        serde_json::from_value(
            json!({"prompt": self.store.session.conversation.held_messages().unwrap()}),
        )
        .unwrap()
    }

    fn assert_body(&self, want: &str) {
        assert_eq!(self.store.render().unwrap(), want);
        let through = self.store.session.next_seq() - 1;
        let snapshot = self.store.index.pin(&self.store.session).unwrap();
        assert!(snapshot.matches_position(&self.store.session, through));
        assert_eq!(
            snapshot
                .render(&image_render_config(), &self.opts(), false)
                .unwrap(),
            want.as_bytes()
        );
    }
}

fn object_reads(reads: &[Read]) -> Vec<&str> {
    reads
        .iter()
        .filter_map(|read| match read {
            Read::Object(name) if name.contains("-media-") => Some(name.as_str()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn never_stored_media_render_a_marker_before_and_after_a_sealed_reopen() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let mut fx = Fixture::new(cipher).await;
        fx.store.run("gone", photo("look here", 1), None).await;
        let (_, stored) = fx.photo("kept", 2).await;
        let body = fx.store.render().unwrap();
        let marker = broca_protocol::content::media_not_shown_marker(
            &reference(1),
            broca_protocol::MediaMarkerReason::Provenance,
        );
        assert!(body.contains(&marker), "{body}");
        assert!(!shows(&body, 1));
        assert!(shows(&body, 2));
        fx.assert_body(&body);

        // The same absence from a partial index is not evidence that no record stored it, whether
        // a pinned copy or the live index is asked.
        let live = Arc::clone(&fx.store.index.bytes);
        assert!(live.never_stored(&reference(1)));
        assert!(!live.never_stored(&reference(2)));
        fx.store.index.slot().current = false;
        assert!(!live.never_stored(&reference(1)));
        assert!(fx
            .store
            .render()
            .unwrap_err()
            .contains("media_object_missing"));
        fx.store.index.slot().current = true;

        let through = fx.store.session.next_seq() - 1;
        fx.store.seal().await;
        let fx = fx.reopened().await;
        fx.assert_body(&body);
        let replay = SessionIndex::as_of(&fx.store.session, || fx.probe, through, &fx.store.parts)
            .await
            .unwrap();
        let renderer = replay.for_run().renderer();
        assert_eq!(
            renderer(&image_render_config(), &fx.opts(), false, false, None).unwrap(),
            body.as_bytes()
        );

        fx.remove(&stored).await;
        assert!(fx
            .store
            .render()
            .unwrap_err()
            .contains("media_object_missing"));
    }
}

fn walked_through(index: &SessionIndex) -> Option<u64> {
    locked(index.slot().notes.as_ref()?).walked_through()
}

async fn two_copies(cipher: Cipher) -> (Fixture, String, String, String) {
    let mut fx = Fixture::new(cipher).await;
    let (_, first) = fx.photo("old", 3).await;
    fx.text("middle").await;
    fx.cut_at("middle").await;
    let (mid, second) = fx.photo("new", 3).await;
    (fx, first, second, mid)
}

#[tokio::test]
async fn renders_the_same_attachment_with_either_copy_damaged_or_missing() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for case in [
            "missing first",
            "missing second",
            "damaged first",
            "damaged second",
            "both",
        ] {
            let (fx, first, second, _) = two_copies(cipher).await;
            let baseline = fx.store.render().unwrap();
            assert!(shows(&baseline, 3));
            let reads = fx.probe.take();
            assert!(!reads.is_empty());
            assert!(reads
                .iter()
                .all(|read| *read == Read::Object(first.clone())));

            let index = fx.store.index.index().unwrap();
            let default = index
                .render_with_provenance(&image_render_config(), &fx.opts(), false, None)
                .unwrap();
            assert_eq!(default, baseline.as_bytes());
            assert_eq!(
                fx.probe.take(),
                reads,
                "the pinned, healthy source adds no read"
            );

            match case {
                "missing first" => fx.remove(&first).await,
                "missing second" => fx.remove(&second).await,
                "damaged first" => fx.damage(&first).await,
                "damaged second" => fx.damage(&second).await,
                "both" => {
                    fx.remove(&first).await;
                    fx.damage(&second).await;
                }
                _ => unreachable!(),
            }
            if case == "missing first" {
                let old =
                    index.render_with_provenance(&image_render_config(), &fx.opts(), false, None);
                assert_eq!(
                    old.unwrap_err().provider_code.as_deref(),
                    Some("media_object_missing")
                );
            }
            if case == "both" {
                assert!(fx
                    .store
                    .render()
                    .unwrap_err()
                    .contains("media_object_missing"));
            } else {
                fx.assert_body(&baseline);
            }
            let fx = fx.reopened().await;
            if case == "both" {
                assert!(fx
                    .store
                    .render()
                    .unwrap_err()
                    .contains("media_object_missing"));
            } else {
                fx.assert_body(&baseline);
            }
        }
    }
}

#[tokio::test]
async fn refuses_backend_errors_pending_reads_and_wrong_requested_size() {
    let (fx, first, second, _) = two_copies(Cipher::XChaCha20Poly1305).await;
    for fault in [Fault::Io, Fault::Pending] {
        fx.probe.take();
        fx.probe.fail(Read::Object(first.clone()), fault);
        let error = fx
            .store
            .index
            .for_run()
            .render(&image_render_config(), &fx.opts(), false, None)
            .unwrap_err();
        assert_eq!(
            error.class,
            broca_protocol::ErrorClass::Permanent,
            "no retry or text-only request"
        );
        assert!(fx.probe.fired());
        assert_eq!(
            fx.probe.take(),
            [Read::Object(first.clone())],
            "no secondary or record read"
        );
        assert!(shows(&fx.store.render().unwrap(), 3));
    }
    fx.remove(&first).await;
    let projection = Projection::pin(&fx.store.index.slot(), &fx.store.index.objects).unwrap();
    let source = StoreMediaBytes {
        objects: ObjectLookup::Pinned {
            objects: Arc::clone(&projection.objects),
            complete: projection.complete,
        },
        reader: fx.store.index.reader.as_ref().unwrap().objects.clone(),
        fallback: Some(std::panic::AssertUnwindSafe(Fallback::new(&projection))),
    };
    let mut wrong = reference(3);
    wrong.byte_size += 1;
    fx.probe.take();
    assert!(matches!(
        source.read_verified(&wrong),
        Err(MediaReadError::Missing(_))
    ));
    assert!(!object_reads(&fx.probe.take()).contains(&second.as_str()));
    assert_eq!(source.read_verified(&reference(3)).unwrap(), bytes(3));

    fx.probe.take();
    let unloaded = DeploymentKey::unloaded(1);
    let failure = Session::view(fx.probe, addr(), &triple(), &unloaded)
        .await
        .err()
        .unwrap();
    assert!(matches!(
        failure,
        broca_session_store::session::SessionError::Head(
            broca_session_store::head::HeadError::NotLoaded
                | broca_session_store::head::HeadError::NoKey
        )
    ));
    assert!(object_reads(&fx.probe.take()).is_empty());
}

impl Fixture {
    /// An undelivered queued send stores bytes in the ledger without a render capture.
    async fn stored_without_capture(&mut self, submission: &str, n: u32) -> String {
        use broca_session_store::record::{QueuedSend, Retraction};
        let names = self.media_names();
        let records = [
            Record::QueuedSend(QueuedSend {
                wait_for_account: None,
                replaces_send_id: None,
                refuse_spend_limit: None,
                named_speaker: None,
                kept_notice: None,
                media: Vec::new(),
                submission_id: submission.into(),
                send_id: None,
                input: vec![photo(submission, n)],
                setup: Vec::new(),
                written_at_ms: None,
                ts_ms: None,
                request: None,
                receipt: None,
                delivery: None,
                message_marks: None,
            }),
            Record::Retraction(Retraction {
                submission_id: submission.into(),
                failure: None,
                ended: None,
            }),
        ];
        let media = NewInputMedia {
            record: 0,
            message: 0,
            block: 1,
            part: None,
            bytes: bytes(n),
        };
        self.store
            .appends()
            .append_input_media(&records, vec![media], true)
            .await
            .unwrap();
        self.new_name(&names)
    }
}

#[tokio::test]
async fn tries_capture_records_before_walking_and_rereads_the_copy() {
    let mut fx = Fixture::new(Cipher::None).await;
    let (_, first) = fx.photo("old", 3).await;
    fx.text("middle").await;
    fx.cut_at("middle").await;
    let names = fx.media_names();
    let mid = fx.store.session.message_id(2);
    let ordinal = fx.store.session.conversation.placed + 1;
    fx.store
        .append(
            vec![
                start("running", vec![fx.store.config.clone()]),
                input("running", Placement::RunInput, None, said("go")),
                facts(ordinal, mid),
            ],
            true,
        )
        .await;
    let records = [steer(vec![photo("accepted while running", 3)])];
    let media = NewInputMedia {
        record: 0,
        message: 0,
        block: 1,
        part: None,
        bytes: bytes(3),
    };
    fx.store
        .appends()
        .append_input_media(&records, vec![media], true)
        .await
        .unwrap();
    let second = fx.new_name(&names);
    let opts = with_photos(&[3]);
    let config = image_render_config();
    let render = |fx: &Fixture| fx.store.index.for_run().render(&config, &opts, false, None);
    let want = render(&fx).unwrap();
    fx.remove(&first).await;
    fx.probe.take();
    assert_eq!(render(&fx).unwrap(), want);
    let reads = fx.probe.take();
    assert_eq!(object_reads(&reads).first(), Some(&first.as_str()));
    assert!(object_reads(&reads).contains(&second.as_str()));
    assert!(walked_through(&fx.store.index).is_none());
    assert_eq!(render(&fx).unwrap(), want);
    let reads = fx.probe.take();
    assert!(reads.iter().all(|read| matches!(read, Read::Object(_))));
    fx.remove(&second).await;
    assert!(render(&fx).is_err(), "notes are not a cache of bytes");
}

fn with_photos(photos: &[u32]) -> CallOptions {
    let prompt: Vec<_> = photos
        .iter()
        .map(|n| photo("show the saved photo", *n))
        .collect();
    serde_json::from_value(json!({"prompt": prompt})).unwrap()
}

#[tokio::test]
async fn walked_copies_are_tried_in_sequence_order_across_streams() {
    let (mut fx, original, transcript, _) = two_copies(Cipher::None).await;
    fx.text("before-queue").await;
    fx.cut_at("before-queue").await;
    let ledger = fx.stored_without_capture("later-copy", 3).await;
    // The run start identifies the capture, but its input record names the physical copy.
    // Neither that input nor the unplaced queued send is reached by the capture hints.
    let opts = with_photos(&[3]);
    let config = image_render_config();
    let render = || fx.store.index.for_run().render(&config, &opts, false, None);
    let want = render().unwrap();
    fx.remove(&original).await;
    fx.probe.take();
    assert_eq!(render().unwrap(), want);
    assert!(walked_through(&fx.store.index).is_some());
    assert_eq!(object_reads(&fx.probe.take()), [&original, &transcript]);
    fx.remove(&transcript).await;
    assert_eq!(render().unwrap(), want);
    assert_eq!(
        object_reads(&fx.probe.take()),
        [&original, &transcript, &ledger]
    );
}

#[tokio::test]
async fn walks_once_for_all_damaged_media_and_only_publishes_a_complete_walk() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let mut fx = Fixture::new(cipher).await;
        let (_, first) = fx.photo("old-a", 3).await;
        let (_, second) = fx.photo("old-b", 4).await;
        fx.text("first-cut").await;
        fx.cut_at("first-cut").await;
        let copy_a = fx.stored_without_capture("copy-a", 3).await;
        let copy_b = fx.stored_without_capture("copy-b", 4).await;
        for n in 0..22 {
            let run = format!("cut-{n}");
            fx.text(&run).await;
            fx.cut_at(&run).await;
        }
        let opts = with_photos(&[3, 4]);
        let config = image_render_config();
        let render = |index: &SessionIndex| index.for_run().render(&config, &opts, false, None);
        let want = render(&fx.store.index).unwrap();
        for n in [3, 4] {
            assert!(shows(std::str::from_utf8(&want).unwrap(), n));
        }
        fx.remove(&first).await;
        fx.remove(&second).await;
        fx.probe.take();
        assert_eq!(render(&fx.store.index).unwrap(), want);
        let trace = fx.probe.take();
        assert_eq!(object_reads(&trace), [&first, &copy_a, &second, &copy_b]);
        let last_range_index = trace
            .iter()
            .rposition(|read| matches!(read, Read::Range(..)))
            .unwrap();
        let walk_end = &trace[last_range_index];
        assert_eq!(trace.iter().filter(|read| *read == walk_end).count(), 1);
        assert!(
            trace
                .iter()
                .filter(|read| matches!(read, Read::Range(..)))
                .count()
                > 22
        );
        let tried_a = trace
            .iter()
            .position(|read| *read == Read::Object(copy_a.clone()))
            .unwrap();
        assert!(last_range_index < tried_a);
        assert!(trace[tried_a..]
            .iter()
            .all(|read| matches!(read, Read::Object(_))));
        assert_eq!(render(&fx.store.index).unwrap(), want);
        assert!(fx
            .probe
            .take()
            .iter()
            .all(|read| matches!(read, Read::Object(_))));

        let through = fx.store.session.next_seq() - 1;
        for fault in [Fault::Io, Fault::Pending] {
            let replay =
                SessionIndex::as_of(&fx.store.session, || fx.probe, through, &fx.store.parts)
                    .await
                    .unwrap();
            fx.probe.take();
            fx.probe.fail(walk_end.clone(), fault);
            assert_eq!(
                render(&replay).unwrap_err().class,
                broca_protocol::ErrorClass::Permanent
            );
            assert!(fx.probe.fired());
            assert_eq!(object_reads(&fx.probe.take()), [&first]);
            assert!(walked_through(&replay).is_none());
            assert_eq!(render(&replay).unwrap(), want);
            assert!(fx.probe.take().contains(walk_end));
        }

        let pin = fx.store.index.pin(&fx.store.session).unwrap();
        fx.text("new-text").await;
        assert_eq!(render(&fx.store.index).unwrap(), want);
        assert!(
            fx.probe
                .take()
                .iter()
                .all(|read| matches!(read, Read::Object(_))),
            "text-only appends need no record reads"
        );
        let final_a = fx.stored_without_capture("new-copy-a", 3).await;
        fx.remove(&copy_a).await;
        assert!(!pin.matches_position(&fx.store.session, through));
        assert!(
            pin.render(&config, &opts, false).is_err(),
            "a pin cannot read a later copy"
        );
        assert!(!object_reads(&fx.probe.take()).contains(&final_a.as_str()));
        assert_eq!(render(&fx.store.index).unwrap(), want);
        let tail = fx.probe.take();
        assert!(object_reads(&tail).contains(&final_a.as_str()));
        assert!(
            !tail.iter().any(|read| matches!(read, Read::Range(..))),
            "only the new open records are needed"
        );
        assert!(
            pin.render(&config, &opts, false).is_err(),
            "notes from a later projection cannot lend it bytes"
        );
        assert!(!object_reads(&fx.probe.take()).contains(&final_a.as_str()));
        fx.cut_at("new-text").await;
        assert!(walked_through(&fx.store.index).is_none());
        assert_eq!(render(&fx.store.index).unwrap(), want);
        assert!(fx
            .probe
            .take()
            .iter()
            .any(|read| matches!(read, Read::Range(..))));
    }
}

#[tokio::test]
async fn a_render_pin_does_not_follow_the_reverted_branch() {
    let (mut fx, first, second, mid) = two_copies(Cipher::None).await;
    let opts = with_photos(&[3]);
    let config = image_render_config();
    let through = fx.store.session.next_seq() - 1;
    let pin = fx.store.index.pin(&fx.store.session).unwrap();
    let want = pin.render(&config, &opts, false).unwrap();
    fx.remove(&first).await;
    assert_eq!(pin.render(&config, &opts, false).unwrap(), want);
    fx.store
        .session
        .revert(
            &mid,
            vec![
                resend("new-branch", vec![fx.store.config.clone()]),
                input("new-branch", Placement::RunInput, None, said("instead")),
                facts(0, String::new()),
            ],
            None,
            2_000,
        )
        .await
        .unwrap();
    fx.store
        .index
        .absorb(&mut fx.store.session, &fx.store.parts);
    assert!(
        fx.media_names().contains(&second),
        "the abandoned object has not been collected"
    );
    assert!(!pin.matches_position(&fx.store.session, through));
    assert!(walked_through(&fx.store.index).is_none());
    fx.probe.take();
    assert!(fx
        .store
        .index
        .for_run()
        .render(&config, &opts, false, None)
        .is_err());
    assert!(!object_reads(&fx.probe.take()).contains(&second.as_str()));
    assert_eq!(pin.render(&config, &opts, false).unwrap(), want);
}

#[tokio::test]
async fn tool_result_and_attachment_share_the_same_fallback() {
    let mut fx = Fixture::new(Cipher::XChaCha20Poly1305).await;
    crate::store_reads::media_tests::tool_run(&mut fx.store, "tool-photo", 3).await;
    let first = fx.new_name(&[]);
    let tool_message = fx
        .opts()
        .prompt
        .into_iter()
        .find(|msg| {
            msg.content
                .iter()
                .any(|block| matches!(block, ContentBlock::ToolResult(_)))
        })
        .unwrap();
    fx.text("middle").await;
    fx.cut_at("middle").await;
    let (_, second) = fx.photo("attachment", 3).await;
    let mut opts = with_photos(&[3]);
    opts.prompt.insert(0, tool_message);
    let config = image_render_config();
    let render = |fx: &Fixture| {
        fx.store
            .index
            .for_run()
            .render(&config, &opts, false, None)
            .unwrap()
    };
    let want = render(&fx);
    assert_eq!(
        std::str::from_utf8(&want)
            .unwrap()
            .matches(&STANDARD.encode(bytes(3)))
            .count(),
        2
    );
    fx.remove(&first).await;
    fx.probe.take();
    assert_eq!(render(&fx), want);
    assert_eq!(
        object_reads(&fx.probe.take()),
        [&first, &second, &first, &second]
    );
    let fx = fx.reopened().await;
    assert_eq!(render(&fx), want);
}

#[tokio::test]
async fn fallback_does_not_read_objects_from_another_chat() {
    let (fx, first, second, _) = two_copies(Cipher::None).await;
    let foreign = SessionAddr("another-chat".into());
    let mut other_triple = triple();
    other_triple.session = "other".into();
    let other = crate::chat_start::create(
        &fx.probe.backend,
        foreign.clone(),
        other_triple,
        &fx.key,
        false,
    )
    .await
    .unwrap();
    let mut other = Fixture::over(fx.probe, other).await;
    other
        .run("foreign-photo", photo("foreign", 3), Some(3))
        .await;
    let alien = fx
        .probe
        .backend
        .object_names(&foreign)
        .into_iter()
        .find(|name| name.contains("-media-"))
        .unwrap();
    fx.remove(&first).await;
    fx.remove(&second).await;
    fx.probe.take();
    assert!(fx.store.render().is_err());
    assert!(!object_reads(&fx.probe.take()).contains(&alien.as_str()));
    assert!(shows(&other.render().unwrap(), 3));
}
