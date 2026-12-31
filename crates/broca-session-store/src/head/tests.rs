use super::{
    open, seal, stored_cipher, Head, HeadError, MoveResidence, OpenLog, Residence, SessionStart,
    SessionTriple, WrappedKey, HEAD_CONTEXT, HEAD_FORMAT, PLAIN_PAD, SEALED_IMPORT_FEATURE,
    SEALED_IMPORT_FEATURE_V2,
};
use crate::codec::{ByteBuf, DecodeErrorKind, Message as _};
use crate::keys::{random_id, wrap, Cipher, DataKey, DeploymentKey};

mod history_identity;
mod stopped_preview;

cipher_tests!(
    a_sealed_head_opens_with_its_deployment_key,
    billing_repair_requires_its_feature_and_cannot_clear_the_lock,
    a_flipped_byte_anywhere_refuses_the_head,
    sealed_import_head_refuses_start_without_the_feature,
    sealed_import_head_refuses_the_feature_without_start,
    a_head_takes_the_second_version_of_the_feature_only_beside_the_first,
);

/// A head in mode `cipher` and the key it is sealed with: an encrypted head wraps a new data key
/// under `deployment`, and a plain head wraps none.
fn head(deployment: &DeploymentKey, cipher: Cipher) -> (Head, DataKey) {
    let session_id = random_id();
    let (key, keys, field) = match cipher {
        Cipher::XChaCha20Poly1305 => {
            let key = DataKey::generate(1);
            let keys = vec![WrappedKey {
                id: key.id,
                deployment: deployment.id(),
                wrapped: ByteBuf(wrap(deployment, &session_id, &key).unwrap()),
            }];
            (key, keys, None)
        }
        Cipher::None => (DataKey::plain(), Vec::new(), Some(Cipher::None)),
    };
    let head = Head {
        format: HEAD_FORMAT,
        session_id,
        triple: SessionTriple {
            project_root: "/project".into(),
            harness: "broca".into(),
            session: "s".into(),
        },
        incarnation: random_id(),
        history_version: 1,
        residence: Residence::Local(()),
        features: Vec::new(),
        keys,
        generation: random_id(),
        next_seq: 7,
        open_log: Some(OpenLog {
            change: random_id(),
            synced_len: 120,
        }),
        last_change: None,
        transcript_dir: None,
        ledger_dir: None,
        pending: Vec::new(),
        id_index: None,
        cold_since_ms: None,
        appends_in_conversation: None,
        cipher: field,
        start: None,
        earlier: None,
        billing_uncertain: None,
        history_identity: None,
    };
    (head, key)
}

fn billing_repair_requires_its_feature_and_cannot_clear_the_lock(cipher: Cipher) {
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let (mut head, key) = head(&deployment, cipher);
    for (flag, feature) in [(true, false), (false, true), (true, true)] {
        if feature && head.features.is_empty() {
            head.features
                .push(broca_records::floor::BILLING_BINDING_FEATURE.into());
        }
        head.billing_uncertain = Some(flag);
        let read = open(&seal(&head, &key), &deployment);
        if flag && feature {
            assert_eq!(read.unwrap().0.billing_uncertain, Some(true));
        } else {
            assert!(matches!(read, Err(HeadError::Decode(error))
                if error.kind == DecodeErrorKind::BadValue("invalid billing recovery marker")));
        }
    }
}

fn seal_body(body: &[u8], key: &DataKey) -> Vec<u8> {
    let mut stored = match key.cipher() {
        Cipher::XChaCha20Poly1305 => crate::keys::authenticate(key, HEAD_CONTEXT, body),
        Cipher::None => {
            let mut prefix = vec![0; PLAIN_PAD];
            prefix.extend_from_slice(&crate::frame::plain_check(HEAD_CONTEXT, body));
            prefix
        }
    };
    stored.extend_from_slice(body);
    stored
}

/// A head with only one of the archive's start and feature wasn't written by a session store.
fn sealed_import_head_refuses_start_without_the_feature(cipher: Cipher) {
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let (head, key) = head(&deployment, cipher);
    let mut body = head.encode();
    // Field 20, must-understand, length 5: first_ordinal = 901, tag_before = 40.
    body.extend_from_slice(&[0xca, 0x02, 0x05, 0x10, 0x85, 0x07, 0x20, 0x28]);
    let stored = seal_body(&body, &key);
    assert!(matches!(
        open(&stored, &deployment),
        Err(HeadError::Decode(error))
            if error.kind == DecodeErrorKind::BadValue("start without the feature sealed-import/v1")
    ));
}

fn sealed_import_head_refuses_the_feature_without_start(cipher: Cipher) {
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let (mut head, key) = head(&deployment, cipher);
    head.features.push(SEALED_IMPORT_FEATURE.into());
    assert!(matches!(
        open(&seal(&head, &key), &deployment),
        Err(HeadError::Decode(error))
            if error.kind == DecodeErrorKind::BadValue("the feature sealed-import/v1 without start")
    ));
}

/// Such a head wasn't written by a session store either, with or without a start.
fn a_head_takes_the_second_version_of_the_feature_only_beside_the_first(cipher: Cipher) {
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let start = SessionStart {
        first_ordinal: 901,
        tag_before: 40,
    };
    for start in [None, Some(start)] {
        let (mut head, key) = head(&deployment, cipher);
        head.start = start;
        head.features.push(SEALED_IMPORT_FEATURE_V2.into());
        let reason = "the feature sealed-import/v2 without sealed-import/v1";
        assert!(matches!(
            open(&seal(&head, &key), &deployment),
            Err(HeadError::Decode(error)) if error.kind == DecodeErrorKind::BadValue(reason)
        ));
        head.features.push(SEALED_IMPORT_FEATURE.into());
        let opened = open(&seal(&head, &key), &deployment);
        assert_eq!(opened.is_ok(), start.is_some());
    }
}

#[test]
fn move_residences_roundtrip_and_older_readers_refuse_by_name() {
    crate::oneof! {
        #[derive(Debug)]
        enum OlderResidence {
            1 Local(()),
            2 Creating(crate::codec::Id128),
            3 Recovering(crate::codec::Id128),
        }
    }
    let deployment = DeploymentKey::new(1, &[9; 32]);
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for (tag, residence) in [
            (4, Residence::Moving("cut".into())),
            (
                5,
                Residence::Moved(MoveResidence {
                    holder: "receiver".into(),
                    cut_id: "cut".into(),
                    holder_box: None,
                }),
            ),
        ] {
            let (mut head, key) = head(&deployment, cipher);
            let error = OlderResidence::decode(&residence.encode()).unwrap_err();
            assert_eq!(error.at, "OlderResidence");
            assert_eq!(
                error.kind,
                crate::codec::DecodeErrorKind::UnknownVariant(tag)
            );
            head.residence = residence;
            assert_eq!(open(&seal(&head, &key), &deployment).unwrap().0, head);
        }
    }
}

#[test]
fn archive_residence_roundtrips_and_pre_archive_readers_refuse_it() {
    crate::oneof! {
        #[derive(Debug, PartialEq, Eq)]
        enum PreArchiveResidence {
            1 Local(()),
            2 Creating(crate::codec::Id128),
            3 Recovering(crate::codec::Id128),
            4 Moving(String),
            5 Moved(MoveResidence),
        }
    }
    let deployment = DeploymentKey::new(1, &[9; 32]);
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let (mut head, key) = head(&deployment, cipher);
        head.residence = Residence::Archived(super::ArchiveResidence {
            archive: "0123456789abcdef0123456789abcdef".into(),
            cut_id: "fedcba9876543210fedcba9876543210".into(),
        });
        let error = PreArchiveResidence::decode(&head.residence.encode()).unwrap_err();
        assert_eq!(error.kind, crate::codec::DecodeErrorKind::UnknownVariant(6));
        assert_eq!(open(&seal(&head, &key), &deployment).unwrap().0, head);
    }
}

/// A head opens in its own mode, which its stored bytes name. A plain head opens without the
/// deployment key; an encrypted one refuses until the key has loaded.
fn a_sealed_head_opens_with_its_deployment_key(cipher: Cipher) {
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let (head, key) = head(&deployment, cipher);
    let sealed = seal(&head, &key);
    assert_eq!(stored_cipher(&sealed).unwrap(), cipher);
    let (opened, opened_key) = open(&sealed, &deployment).unwrap();
    assert_eq!(opened, head);
    assert_eq!(opened_key.cipher(), cipher);
    let unloaded = open(&sealed, &DeploymentKey::unloaded(1)).map(|(head, _)| head);
    match cipher {
        Cipher::XChaCha20Poly1305 => {
            assert!(
                matches!(unloaded, Err(HeadError::NotLoaded)),
                "{unloaded:?}"
            )
        }
        Cipher::None => assert_eq!(unloaded.unwrap(), head),
    }
}

/// One flipped byte anywhere in a stored head refuses it: a head never opens changed, in either
/// mode.
fn a_flipped_byte_anywhere_refuses_the_head(cipher: Cipher) {
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let (head, key) = head(&deployment, cipher);
    let sealed = seal(&head, &key);
    for at in 0..sealed.len() {
        let mut flipped = sealed.clone();
        flipped[at] ^= 0x10;
        assert!(open(&flipped, &deployment).is_err(), "flip at {at}");
    }
}

#[test]
fn a_changed_head_or_another_deployment_key_refuses() {
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let (head, key) = head(&deployment, Cipher::XChaCha20Poly1305);
    let mut sealed = seal(&head, &key);
    // Changing the next seq in the body, keeping the tag.
    let mut changed = head.clone();
    changed.next_seq = 1;
    let tag_len = sealed.len() - head.encode().len();
    let mut forged = sealed[..tag_len].to_vec();
    forged.extend_from_slice(&changed.encode());
    assert!(matches!(
        open(&forged, &deployment),
        Err(HeadError::Authentication)
    ));
    // A different deployment key with the same id can't unwrap the data key.
    assert!(matches!(
        open(&sealed, &DeploymentKey::new(1, &[8; 32])),
        Err(HeadError::Unwrap(_))
    ));
    // A deployment key the head has no entry for.
    assert!(matches!(
        open(&sealed, &DeploymentKey::new(2, &[9; 32])),
        Err(HeadError::NoKey)
    ));
    sealed.truncate(10);
    assert!(matches!(
        open(&sealed, &deployment),
        Err(HeadError::Malformed)
    ));
}

/// A plain head changed in its body, keeping its check, fails the check. Its check holds no key,
/// so someone who recomputes it can change a plain head undetected: plain mode gives up
/// protection against deliberate edits by design.
#[test]
fn a_changed_plain_head_fails_its_check() {
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let (head, key) = head(&deployment, Cipher::None);
    let sealed = seal(&head, &key);
    let mut changed = head.clone();
    changed.next_seq = 1;
    let prefix = sealed.len() - head.encode().len();
    let mut forged = sealed[..prefix].to_vec();
    forged.extend_from_slice(&changed.encode());
    assert!(matches!(
        open(&forged, &deployment),
        Err(HeadError::Authentication)
    ));
    assert_eq!(open(&seal(&changed, &key), &deployment).unwrap().0, changed);
}

/// A head's mode can't be flipped. An encrypted head that names plain mode, keeping its bytes,
/// fails the plain check (and still wraps a key, which no plain head does); a plain head that
/// no longer names its mode is read as encrypted and wraps no key, which no encrypted head
/// lacks. Each refuses as `Authentication`, damage, under the loaded key and without it, and is
/// never read in its first mode.
#[test]
fn a_flipped_head_mode_refuses_as_damage_both_ways() {
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let unloaded = DeploymentKey::unloaded(1);
    for (from, to) in [
        (Cipher::XChaCha20Poly1305, Some(Cipher::None)),
        (Cipher::None, None),
    ] {
        let (head, key) = head(&deployment, from);
        let sealed = seal(&head, &key);
        let mut flipped = head.clone();
        flipped.cipher = to;
        let prefix = sealed.len() - head.encode().len();
        let mut forged = sealed[..prefix].to_vec();
        forged.extend_from_slice(&flipped.encode());
        assert_ne!(stored_cipher(&forged).unwrap(), from);
        for opener in [&deployment, &unloaded] {
            let opened = open(&forged, opener).map(|(head, _)| head);
            assert!(
                matches!(opened, Err(HeadError::Authentication)),
                "a {from:?} head flipped to {to:?}: {opened:?}"
            );
        }
    }
    // A plain head given a key ring copied from an encrypted head still fails: its prefix is a
    // plain check, not the tag the ring's key would check.
    let (encrypted, _) = head(&deployment, Cipher::XChaCha20Poly1305);
    let (plain, key) = head(&deployment, Cipher::None);
    let sealed = seal(&plain, &key);
    let mut flipped = plain.clone();
    flipped.cipher = None;
    flipped.keys = encrypted.keys.clone();
    let prefix = sealed.len() - plain.encode().len();
    let mut forged = sealed[..prefix].to_vec();
    forged.extend_from_slice(&flipped.encode());
    assert!(open(&forged, &deployment).is_err());
}
