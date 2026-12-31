use super::session_hold::raw_append;
use super::{addr, block_on, deployment, triple, Cipher, MemoryBackend, Session, SessionBackend};
use crate::checkpoint::Checkpoint;
use crate::codec::{
    put_nested, put_one, put_req, DecodeError, DecodeErrorKind, Fields, Message as _, Wire,
};
use crate::fold::operations::{ManifestRef, Owner};
use crate::frame::{self, FrameRead, FrameStream};
use crate::log::{ChainBase, LogEncoder, LogEnd, LogError, LogReader};
use crate::record::{BillingBinding, Record, RunStart};
use crate::session::{chain_base, log_bind, readable_features, SessionError};
use broca_records::floor::BILLING_BINDING_FEATURE;

cipher_tests!(
    billing_binding_empty_body_is_present_even_after_seal,
    billing_binding_latched_at_zero_episodes_reopens_from_checkpoint,
    billing_binding_invalid_bodies_refuse_ledger_and_checkpoint_load,
    billing_binding_previous_reader_refuses_each_new_shape,
    billing_binding_repeated_latch_refuses_replay,
);

const KIND: u32 = 122;
const EMPTY_OWNER_FIELD: &[u8] = &[0x9a, 0x01, 0x00];

pub(in crate::session) fn binding(
    linked: bool,
    agent: Option<&str>,
    project: Option<&str>,
    changed: bool,
) -> Record {
    Record::BillingBinding(BillingBinding::new_unchecked(
        linked,
        agent.map(str::to_owned),
        project.map(str::to_owned),
        changed,
    ))
}

pub(in crate::session) fn named_link(changed: bool) -> Record {
    binding(
        true,
        Some(" synthetic agent "),
        Some(" synthetic project "),
        changed,
    )
}

pub(in crate::session) fn assert_binding(owner: &Owner, expected: &Record) {
    let Record::BillingBinding(expected) = expected else {
        panic!("expected a billing binding record");
    };
    let actual = owner.billing_binding().expect("binding is present");
    assert_eq!(actual.billed_to_parent(), expected.billed_to_parent());
    assert_eq!(actual.agent_id(), expected.agent_id());
    assert_eq!(actual.project_id(), expected.project_id());
    assert_eq!(actual.changed(), expected.changed());
}

fn assert_unnamed(owner: &Owner, changed: bool) {
    let binding = owner.billing_binding().expect("binding is present");
    assert!(!binding.billed_to_parent());
    assert_eq!((binding.agent_id(), binding.project_id()), (None, None));
    assert_eq!(binding.changed(), changed);
}

fn billing_binding_empty_body_is_present_even_after_seal(cipher: Cipher) {
    let store = MemoryBackend::default();
    let key = deployment(cipher);
    block_on(async {
        let session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let (_, _, prior) = session.read_open_log().await.unwrap();
        assert!(prior.operational.owner.encode().is_empty());
        let absent = Checkpoint::decode(&prior.encode()).unwrap();
        assert!(absent.operational.owner.billing_binding().is_none());

        let ordinary = Record::decode(KIND, &[]).unwrap();
        assert!(ordinary.encode_body().is_empty());
        append_body(&session, &[]).await;
        drop(session);

        let mut loaded = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_unnamed(&loaded.operations.owner, false);
        let sealed = loaded.seal(None, 11).await.unwrap();
        assert_eq!(sealed.index_entries, 0);
        let (_, _, checkpoint) = loaded.read_open_log().await.unwrap();
        assert_eq!(checkpoint.operational.owner.encode(), EMPTY_OWNER_FIELD);
        assert_unnamed(&checkpoint.operational.owner, false);
        loaded.close().await.unwrap();
        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_unnamed(&reopened.operations.owner, false);
    });
}

fn billing_binding_latched_at_zero_episodes_reopens_from_checkpoint(cipher: Cipher) {
    let store = MemoryBackend::default();
    let key = deployment(cipher);
    block_on(async {
        let session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let first = Record::decode(KIND, &[]).unwrap();
        let latch = Record::decode(KIND, &[0x40, 0x01]).unwrap();
        raw_append(&session, &[first, latch]).await;
        drop(session);

        let mut loaded = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(loaded.operations.owner.episodes, 0);
        assert_unnamed(&loaded.operations.owner, true);
        loaded.seal(None, 11).await.unwrap();
        let (records, _, checkpoint) = loaded.read_open_log().await.unwrap();
        assert!(records.iter().all(|(_, record)| record.kind() != KIND));
        assert_eq!(checkpoint.operational.owner.episodes, 0);
        assert_unnamed(&checkpoint.operational.owner, true);
        loaded.close().await.unwrap();
        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_unnamed(&reopened.operations.owner, true);
    });
}

async fn append_body(session: &Session<&MemoryBackend>, body: &[u8]) {
    let (log, offset) = session.open_log();
    let key = session.key.frame_key();
    let bind = log_bind(&session.head().session_id, &log);
    let skeleton = session
        .encoder
        .batch(&[Record::decode(KIND, &[]).unwrap()])
        .unwrap();
    let FrameRead::Frame {
        header,
        body: empty,
        ..
    } = frame::open(&skeleton.bytes, |_| Some(&key), &bind).unwrap()
    else {
        panic!("expected a complete ledger frame");
    };
    assert_eq!(u32::from(header.kind), KIND);
    assert_eq!(header.stream, FrameStream::Ledger);
    assert_eq!(header.flags, 0);
    assert!(empty.is_empty());
    let frame = frame::seal(&header, body, &key, &bind).unwrap();
    session
        .backend
        .append_log(&addr(), &log, &frame, offset, session.head_version(), true)
        .await
        .unwrap();
}

fn checkpoint_with_raw_binding(checkpoint: &Checkpoint, binding: &[u8]) -> Vec<u8> {
    // The creation checkpoint has no operational facts except the required empty Owner.
    assert_eq!(checkpoint.operational.encode(), [0xb2, 0x02, 0x00]);
    let mut body = Vec::new();
    put_req(&mut body, 1, false, &checkpoint.covers_through);
    put_req(&mut body, 2, false, &checkpoint.next_seq);
    put_one(&mut body, 3, false, &checkpoint.conversation);
    put_nested(&mut body, 4, false, |operations| {
        put_nested(operations, 19, false, |owner| {
            put_nested(owner, 9, true, |out| out.extend_from_slice(binding));
        });
    });
    body
}

fn replace_initial_checkpoint(
    session: &Session<&MemoryBackend>,
    body: &[u8],
    checkpoint: &Checkpoint,
) {
    let (log, _) = session.open_log();
    let encoder = LogEncoder::new(
        session.key.frame_key(),
        log_bind(&session.head().session_id, &log),
        checkpoint.next_seq,
        ChainBase::default(),
    );
    session
        .backend
        .set_log(&addr(), &log, encoder.checkpoint(body).unwrap().bytes);
}

fn billing_binding_invalid_bodies_refuse_ledger_and_checkpoint_load(cipher: Cipher) {
    use DecodeErrorKind::{BadUtf8, BadValue, MustUnderstand, WrongWire};
    let key = deployment(cipher);
    let default = BadValue("required field written with its default value");
    let bad_bool = BadValue("bool other than 0 or 1");
    let examples: &[(&[u8], &'static str, DecodeErrorKind)] = &[
        (
            &[0x10, 0x00],
            "BillingBinding.billed_to_parent",
            default.clone(),
        ),
        (&[0x10, 0x02], "bool", bad_bool.clone()),
        (&[0x40, 0x00], "BillingBinding.changed", default),
        (&[0x40, 0x02], "bool", bad_bool),
        (
            &[0x22, 0x00],
            "BillingBinding.agent_id",
            BadValue("blank identifier"),
        ),
        (
            &[0x32, 0x02, b' ', b'\t'],
            "BillingBinding.project_id",
            BadValue("blank identifier"),
        ),
        (&[0x22, 0x01, 0xff], "string", BadUtf8),
        (
            &[0x20, 0x01],
            "BillingBinding.agent_id",
            WrongWire {
                expected: Wire::Len,
                found: Wire::Varint,
            },
        ),
        (&[0x58, 0x01], "BillingBinding", MustUnderstand { field: 5 }),
    ];
    block_on(async {
        for (body, at, kind) in examples {
            let expected = DecodeError::new(at, kind.clone());
            let store = MemoryBackend::default();
            let session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let (_, _, checkpoint) = session.read_open_log().await.unwrap();
            assert_unnamed(
                &Checkpoint::decode(&checkpoint_with_raw_binding(&checkpoint, &[]))
                    .unwrap()
                    .operational
                    .owner,
                false,
            );

            append_body(&session, body).await;
            let error = Session::load(&store, addr(), &triple(), &key)
                .await
                .err()
                .unwrap();
            let SessionError::Log(LogError::Undecodable { error, .. }) = error else {
                panic!("expected authenticated ledger decode refusal, got {error:?}");
            };
            assert_eq!(error, expected, "ledger body {body:?}");

            // Replace the initial checkpoint instead of asking the normal writer to encode
            // malformed fields. The original head still names the same log and synced bound.
            let raw = checkpoint_with_raw_binding(&checkpoint, body);
            replace_initial_checkpoint(&session, &raw, &checkpoint);
            drop(session);
            let error = Session::load(&store, addr(), &triple(), &key)
                .await
                .err()
                .unwrap();
            let SessionError::Log(LogError::Checkpoint(error)) = error else {
                panic!("expected authenticated checkpoint decode refusal, got {error:?}");
            };
            assert_eq!(error, expected.to_string(), "checkpoint body {body:?}");
        }
    });
}

crate::message! {
    @fixture
    #[derive(Debug)]
    struct PreviousOwner {
        1 req episodes: u64,
        2 opt first_principal: serde_json::Value,
        3 req any_unrecorded_principal: bool,
        4 rep principals: serde_json::Value,
        5 opt scope: serde_json::Value,
        6 opt first_start: RunStart,
        7 opt adopted_session_class: String,
        8 opt opened_plan: ManifestRef,
    }
}

fn previous_base(bytes: &[u8]) -> Result<ChainBase, String> {
    fn message_at(bytes: &[u8], number: u32) -> Result<&[u8], DecodeError> {
        for field in Fields::new(bytes, "Checkpoint") {
            let field = field?;
            if field.number == number {
                return crate::codec::len_payload(field.raw, "Checkpoint");
            }
        }
        Err(DecodeError::new("Checkpoint", DecodeErrorKind::Missing))
    }
    let owner = message_at(bytes, 4).and_then(|operations| message_at(operations, 19));
    PreviousOwner::decode(owner.map_err(|error| error.to_string())?)
        .map_err(|error| error.to_string())?;
    chain_base(bytes)
}

async fn previous_replay(session: &Session<&MemoryBackend>) -> Result<(), LogError> {
    let (log, _) = session.open_log();
    let len = session.backend.log_end(&addr(), &log).await.unwrap();
    let bytes = session
        .backend
        .read_log(&addr(), &log, 0..len)
        .await
        .unwrap();
    let key = session.key.frame_key();
    let bind = log_bind(&session.head().session_id, &log);
    let mut reader = LogReader::new(&bytes, &key, &bind, 0, previous_base);
    while reader
        .next_batch_decoding(|kind, bytes| match kind {
            1..=10 | 64..=121 => Record::decode(kind, bytes),
            _ => Err(DecodeError::new(
                "Record",
                DecodeErrorKind::UnknownVariant(kind.into()),
            )),
        })?
        .is_some()
    {}
    assert_eq!(reader.finish().end, LogEnd::Clean);
    Ok(())
}

fn billing_binding_previous_reader_refuses_each_new_shape(cipher: Cipher) {
    let store = MemoryBackend::default();
    let key = deployment(cipher);
    block_on(async {
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        previous_replay(&session).await.unwrap();
        let previous_names: Vec<_> = readable_features()
            .iter()
            .copied()
            .filter(|&feature| feature != BILLING_BINDING_FEATURE)
            .collect();
        let readable = |head: &crate::head::Head, names: &[&str]| {
            head.features
                .iter()
                .all(|feature| names.contains(&feature.as_str()))
        };
        assert!(readable(session.head(), &previous_names));
        // Mark the synthetic session explicitly so the feature check is independent of the
        // missing kind and missing field checks below.
        session
            .require_record_feature(BILLING_BINDING_FEATURE)
            .await
            .unwrap();
        let (stored, _) = store.read_head(&addr()).await.unwrap().unwrap();
        let (head, _) = crate::head::open(&stored, &key).unwrap();
        assert!(readable(&head, readable_features()));
        assert!(!readable(&head, &previous_names));

        append_body(&session, &[]).await;
        assert!(matches!(
            previous_replay(&session).await,
            Err(LogError::Undecodable {
                error: DecodeError {
                    kind: DecodeErrorKind::UnknownVariant(122),
                    ..
                },
                ..
            })
        ));
        drop(session);

        let mut loaded = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        loaded.seal(None, 11).await.unwrap();
        let error = previous_replay(&loaded).await.unwrap_err();
        let LogError::Checkpoint(error) = error else {
            panic!("expected authenticated checkpoint decode refusal, got {error:?}");
        };
        assert_eq!(
            error,
            DecodeError::new(
                "PreviousOwner",
                DecodeErrorKind::MustUnderstand { field: 9 }
            )
            .to_string()
        );
    });
}

fn billing_binding_repeated_latch_refuses_replay(cipher: Cipher) {
    let store = MemoryBackend::default();
    let key = deployment(cipher);
    block_on(async {
        let session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let ordinary = Record::decode(KIND, &[]).unwrap();
        let latch = Record::decode(KIND, &[0x40, 0x01]).unwrap();
        raw_append(&session, &[ordinary, latch.clone(), latch]).await;
        drop(session);
        let error = Session::load(&store, addr(), &triple(), &key)
            .await
            .err()
            .unwrap();
        assert!(matches!(error, SessionError::Fold(why) if why.contains("permanently locked")));
    });
}
