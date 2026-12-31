use super::{head, seal_body};
use crate::codec::{put_one, ByteBuf, DecodeErrorKind, Id128, Message as _, Wire};
use crate::directory::PageRef;
use crate::head::{
    open, open_with_data_key, preview_restore_keys, seal, EarlierParts, HeadError, LastChange,
    OpenLog, PendingDeletion, Residence, SessionStart, SessionTriple, WrappedKey, TAG_LEN,
};
use crate::keys::{Cipher, DeploymentKey};
use broca_records::floor::{REPLACED_HISTORY_FEATURE, SESSION_STORAGE_FEATURE};

cipher_tests!(
    marked_head_bytes_and_the_previous_reader,
    history_identity_refuses_bad_wire_fields,
    history_identity_semantics_follow_authentication_but_precede_restore_hints,
);

// Freeze the head shape before the replacement field was added, including the archive fields.
crate::message! {
    @fixture
    #[derive(Debug)]
    struct PreviousHead {
        1 req format: u32,
        2 req session_id: Id128,
        3 req triple: SessionTriple,
        4 req incarnation: Id128,
        5 req history_version: u64,
        6 req residence: Residence,
        7 rep features: String,
        8 rep keys: WrappedKey,
        9 req generation: Id128,
        10 req next_seq: u64,
        11 opt open_log: OpenLog,
        12 opt last_change: LastChange,
        13 opt transcript_dir: PageRef,
        14 opt ledger_dir: PageRef,
        15 rep pending: PendingDeletion,
        16 opt id_index: String,
        17 opt cold_since_ms: u64,
        18 opt appends_in_conversation: bool,
        19 opt [must] cipher: Cipher,
        20 opt [must] start: SessionStart,
        21 opt [must] earlier: EarlierParts,
    }
}

const IDENTITY: Id128 = Id128([0x33; 16]);

fn marked_head_bytes_and_the_previous_reader(cipher: Cipher) {
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let (mut head, key) = head(&deployment, cipher);
    head.incarnation = Id128([2; 16]);
    head.features.push(SESSION_STORAGE_FEATURE.into());

    let unmarked = seal(&head, &key);
    let previous = PreviousHead::decode(&unmarked[TAG_LEN..]).unwrap();
    assert_eq!(previous.features, [SESSION_STORAGE_FEATURE]);
    assert_eq!(previous.incarnation, head.incarnation);
    assert_eq!(&unmarked[TAG_LEN..], previous.encode());
    assert_eq!(open(&unmarked, &deployment).unwrap().0, head);
    assert_eq!(head.served_incarnation(), head.incarnation);

    // Field 23, must-understand, length 16. Test the previous decoder before adding any
    // unknown feature name, so only the field itself can make it refuse.
    let field = b"\xfa\x02\x103333333333333333";
    let mut marked = previous.encode();
    marked.extend_from_slice(field);
    assert_eq!(
        PreviousHead::decode(&marked).unwrap_err().kind,
        DecodeErrorKind::MustUnderstand { field: 23 }
    );

    // Pin the feature's bytes too. Field 7 follows the previous feature and precedes keys.
    let feature = b"\x72\x11record-fields/v33";
    let name = SESSION_STORAGE_FEATURE.as_bytes();
    let at = marked.windows(name.len()).position(|w| w == name).unwrap() + name.len();
    marked.splice(at..at, feature.iter().copied());
    head.features.push(REPLACED_HISTORY_FEATURE.into());
    head.history_identity = Some(IDENTITY);
    let stored = seal(&head, &key);
    assert_eq!(&stored[TAG_LEN..], marked);
    let opened = open(&stored, &deployment).unwrap().0;
    assert_eq!(opened, head);
    assert_eq!(opened.served_incarnation(), IDENTITY);
    assert_eq!(
        crate::head::stored_incarnation(&stored).unwrap(),
        head.incarnation
    );

    let mut hints = None;
    let mut bad_tag = stored;
    bad_tag[TAG_LEN - 1] ^= 1;
    let preview = preview_restore_keys(&bad_tag, |reported| hints = Some(reported));
    match cipher {
        Cipher::XChaCha20Poly1305 => {
            assert_eq!(preview.unwrap(), head.triple);
            assert_eq!(hints, Some(vec![deployment.id()]));
            assert!(matches!(
                open(&bad_tag, &deployment),
                Err(HeadError::Authentication)
            ));
        }
        Cipher::None => {
            assert!(matches!(preview, Err(HeadError::Authentication)));
            assert_eq!(hints, None);
        }
    }
}

fn history_identity_refuses_bad_wire_fields(cipher: Cipher) {
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let (mut head, key) = head(&deployment, cipher);
    head.features.push(REPLACED_HISTORY_FEATURE.into());
    let body = head.encode();
    let cases = [
        (
            "Head.history_identity",
            DecodeErrorKind::WrongWire {
                expected: Wire::Len,
                found: Wire::Varint,
            },
        ),
        ("id128", DecodeErrorKind::BadValue("id is not 16 bytes")),
        ("Head.history_identity", DecodeErrorKind::Duplicate),
        (
            "Head.history_identity",
            DecodeErrorKind::BadValue("must-understand bit differs from the field's declaration"),
        ),
    ];
    for (i, (at, kind)) in cases.into_iter().enumerate() {
        let mut body = body.clone();
        match i {
            0 => put_one(&mut body, 23, true, &1u64),
            1 => put_one(&mut body, 23, true, &ByteBuf(vec![1; 15])),
            2 => {
                put_one(&mut body, 23, true, &IDENTITY);
                put_one(&mut body, 23, true, &IDENTITY);
            }
            3 => put_one(&mut body, 23, false, &IDENTITY),
            _ => unreachable!(),
        }
        let stored = seal_body(&body, &key);
        assert!(matches!(
            open(&stored, &deployment),
            Err(HeadError::Decode(error)) if error.at == at && error.kind == kind
        ));
    }
}

fn history_identity_semantics_follow_authentication_but_precede_restore_hints(cipher: Cipher) {
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let (mut head, key) = head(&deployment, cipher);
    head.incarnation = Id128([2; 16]);
    for (identity, feature, reason) in [
        (Id128([0; 16]), true, "history_identity is zero"),
        (
            head.incarnation,
            true,
            "history_identity equals incarnation",
        ),
        (
            IDENTITY,
            false,
            "history_identity without the feature record-fields/v33",
        ),
    ] {
        head.history_identity = Some(identity);
        head.features = feature
            .then(|| REPLACED_HISTORY_FEATURE.to_owned())
            .into_iter()
            .collect();
        let mut stored = seal(&head, &key);
        let assert_semantic = |result| {
            let Err(HeadError::Decode(error)) = result else {
                panic!("expected a semantic refusal, got {result:?}");
            };
            assert_eq!(error.at, "Head");
            assert_eq!(error.kind, DecodeErrorKind::BadValue(reason));
        };
        assert_semantic(open(&stored, &deployment).map(|_| ()));
        assert_semantic(open_with_data_key(&stored, &key).map(|_| ()));

        let preview = |bytes: &[u8]| {
            preview_restore_keys(bytes, |_| panic!("a contradictory head reported key hints"))
                .map(|_| ())
        };
        assert_semantic(preview(&stored));
        stored[TAG_LEN - 1] ^= 1;
        assert!(matches!(
            open(&stored, &deployment),
            Err(HeadError::Authentication)
        ));
        assert!(matches!(
            open_with_data_key(&stored, &key),
            Err(HeadError::Authentication)
        ));
        assert_semantic(preview(&stored));

        // The fuzz harness seals a raw head body before checking the semantic refusal.
        let body = head.encode();
        match cipher {
            Cipher::XChaCha20Poly1305 => {
                crate::fuzzing::head_checkpoint(&[&[1][..], &body].concat())
            }
            Cipher::None => crate::fuzzing::plain(&[&[2, 1][..], &body].concat()),
        }
    }
}
