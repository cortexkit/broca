use super::super::{group_key, NameRef, OpeningAgentId, SessionReference};
use super::*;
use broca_session_store::codec::hex;
use std::io::Cursor;

const EXCHANGE: NonZeroU128 = NonZeroU128::new(0x0123456789abcdeffedcba9876543210).unwrap();

fn encode(snapshot: &Snapshot) -> Vec<u8> {
    let mut bytes = Vec::new();
    snapshot.write_checkpoint(&mut bytes).unwrap();
    assert_eq!(snapshot.checkpoint_len().unwrap(), bytes.len() as u64);
    bytes
}

fn decode(bytes: &[u8]) -> Result<Snapshot, CheckpointError> {
    Snapshot::read_checkpoint(bytes, bytes.len() as u64)
}

#[test]
fn outgoing_checkpoint_pins_group_keys_and_empty_payload() {
    let text = "same-é\0name";
    let reference = SessionReference(text.into());
    let agent = OpeningAgentId::new(text).unwrap();
    assert_eq!(
        hex(&group_key(NameRef::SessionRef(&reference))),
        "9b774951e966d5f1a23de3af6459dff32966509b7d79b8ee51751481fa8d8bc4"
    );
    assert_eq!(
        hex(&group_key(NameRef::AgentId(&agent))),
        "0e597a4afef695bf53d234ea79d0b680a45b39c53dc9ab77c90f491877614f42"
    );
    let empty = Snapshot::for_exchange(EXCHANGE, []);
    let bytes = encode(&empty);
    assert_eq!(
        hex(&bytes),
        "42524350543030310123456789abcdeffedcba98765432100000000000000000"
    );
    let reopened = decode(&bytes).unwrap();
    assert!(reopened.is_empty());
    assert_eq!(reopened.exchange_id(), EXCHANGE);
}

fn payload(groups: &[(u8, &[u8])]) -> Vec<u8> {
    let mut bytes = b"BRCPT001".to_vec();
    bytes.extend_from_slice(&EXCHANGE.get().to_be_bytes());
    bytes.extend_from_slice(&(groups.len() as u64).to_le_bytes());
    for (key, entries) in groups {
        bytes.extend_from_slice(&[*key; 32]);
        bytes.extend_from_slice(&(entries.len() as u64).to_le_bytes());
        for digest in *entries {
            bytes.extend_from_slice(&[*digest; 32]);
        }
    }
    bytes
}

#[test]
fn outgoing_checkpoint_rejects_malformed_payloads() {
    let valid = payload(&[(1, &[2, 3]), (2, &[1])]);
    assert_eq!(encode(&decode(&valid).unwrap()), valid);

    let mut unknown_version = valid.clone();
    unknown_version[7] = b'3';
    let mut zero_exchange = valid.clone();
    zero_exchange[8..24].fill(0);
    let mut group_count_overflow = valid.clone();
    group_count_overflow[24..32].copy_from_slice(&u64::MAX.to_le_bytes());
    let mut impossible_group_count = valid.clone();
    impossible_group_count[24..32].copy_from_slice(&100u64.to_le_bytes());
    let mut entry_count_overflow = valid.clone();
    entry_count_overflow[64..72].copy_from_slice(&u64::MAX.to_le_bytes());
    let mut impossible_entry_count = valid.clone();
    impossible_entry_count[64..72].copy_from_slice(&3u64.to_le_bytes());
    let mut zero_entries = valid.clone();
    zero_entries[64..72].fill(0);
    let mut trailing = valid.clone();
    trailing.push(42);
    for (bytes, expected) in [
        (unknown_version, CheckpointError::Version),
        (zero_exchange, CheckpointError::Exchange),
        (payload(&[(2, &[3]), (1, &[4])]), CheckpointError::Order),
        (payload(&[(1, &[3]), (1, &[4])]), CheckpointError::Order),
        (payload(&[(1, &[3, 2])]), CheckpointError::Order),
        (payload(&[(1, &[3, 3])]), CheckpointError::Order),
        (zero_entries, CheckpointError::EmptyGroup),
        (trailing, CheckpointError::TrailingData),
        (impossible_group_count, CheckpointError::Length),
        (group_count_overflow, CheckpointError::Length),
        (impossible_entry_count, CheckpointError::Length),
        (entry_count_overflow, CheckpointError::Length),
    ] {
        assert_eq!(decode(&bytes).err(), Some(expected));
    }

    // Both an accurate short length and an overstated length must refuse every truncation.
    for cut in 0..valid.len() {
        assert!(decode(&valid[..cut]).is_err());
        assert!(Snapshot::read_checkpoint(&valid[..cut], valid.len() as u64).is_err());
    }
    let mut reader = Cursor::new(&valid);
    let bounded = payload(&[]).len() as u64;
    assert_eq!(
        Snapshot::read_checkpoint(&mut reader, bounded).err(),
        Some(CheckpointError::Length)
    );
    assert_eq!(reader.position(), bounded, "did not read beyond the bound");
    let mut longer = valid.clone();
    longer.extend_from_slice(b"two more bytes");
    let mut reader = Cursor::new(longer);
    let expected_len = valid.len() as u64;
    assert_eq!(
        Snapshot::read_checkpoint(&mut reader, expected_len).err(),
        Some(CheckpointError::TrailingData)
    );
    assert_eq!(reader.position(), expected_len + 1, "one-byte EOF probe");
}

#[test]
fn outgoing_checkpoint_keeps_unknown_addresses_separate_from_receipts() {
    let predecessor = Snapshot::for_exchange(EXCHANGE, []).with_unknown_addresses(["z", "a"]);
    let current_id = NonZeroU128::new(EXCHANGE.get() + 1).unwrap();
    let current = Snapshot::for_exchange(current_id, []).with_unknown_addresses(["b", "a"]);
    let bytes = encode(&predecessor.union(&current).unwrap());
    assert_eq!(&bytes[..8], b"BRCPT002");
    assert_eq!(u64::from_le_bytes(bytes[32..40].try_into().unwrap()), 3);
    let reopened = decode(&bytes).unwrap();
    for known in ["a", "b", "z"] {
        assert!(reopened.unknown_address(|| known.into()));
    }
    assert!(!reopened.unknown_address(|| "unrelated".into()));
    assert!(reopened.is_empty(), "the addresses are not receipt groups");
    let expired = Snapshot::for_expired_exchange(current_id);
    assert!(!expired.unknown_address(|| "a".into()));

    let mut repeated = bytes.clone();
    repeated.copy_within(40..72, 72);
    assert_eq!(decode(&repeated).err(), Some(CheckpointError::Order));
    assert_eq!(
        decode(&bytes[..bytes.len() - 1]).err(),
        Some(CheckpointError::Length)
    );
}

#[tokio::test]
async fn outgoing_checkpoint_io_refusals_do_not_expose_the_underlying_error() {
    use std::error::Error;

    const SECRET: &str = "fixture-private-checkpoint-io-details";
    struct Fault;
    impl Read for Fault {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other(SECRET))
        }
    }
    impl Write for Fault {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::other(SECRET))
        }
        fn flush(&mut self) -> io::Result<()> {
            Err(io::Error::other(SECRET))
        }
    }

    let ((), logs) = broca_test_support::capture_logs(async {
        let empty = Snapshot::for_exchange(EXCHANGE, []);
        let valid = payload(&[]);
        let length = empty.checkpoint_len().unwrap();
        for (error, expected) in [
            (
                Snapshot::read_checkpoint(Fault, length).err(),
                CheckpointError::Read,
            ),
            (
                Snapshot::read_checkpoint(valid.as_slice().chain(Fault), length).err(),
                CheckpointError::Read,
            ),
            (empty.write_checkpoint(Fault).err(), CheckpointError::Write),
        ] {
            let error = error.unwrap();
            assert_eq!(error, expected);
            assert!(!format!("{error} {error:?}").contains(SECRET));
            assert!(error.source().is_none());
        }
    })
    .await;
    assert!(logs.is_empty());
}

#[test]
fn outgoing_checkpoint_union_shares_disjoint_groups_and_merges_overlaps() {
    let old = decode(&payload(&[(1, &[8]), (3, &[2, 4, 6]), (5, &[2])])).unwrap();
    let mut bytes = payload(&[(2, &[7]), (3, &[1, 4, 7]), (5, &[2])]);
    bytes[8..24].copy_from_slice(&2u128.to_be_bytes());
    let new = decode(&bytes).unwrap();

    let union = old.union(&new).unwrap();
    assert_eq!(union.exchange_id(), new.exchange_id());
    assert!(Arc::ptr_eq(
        &union.groups[0].entries,
        &old.groups[0].entries
    ));
    assert!(Arc::ptr_eq(
        &union.groups[1].entries,
        &new.groups[0].entries
    ));
    assert!(Arc::ptr_eq(
        &union.groups[3].entries,
        &old.groups[2].entries
    ));
    assert_eq!(
        union.groups[2].entries.as_slice(),
        &[[1; 32], [2; 32], [4; 32], [6; 32], [7; 32]]
    );
    assert_eq!(
        union.union(&new).err(),
        Some(CheckpointError::ReusedExchange)
    );
}
