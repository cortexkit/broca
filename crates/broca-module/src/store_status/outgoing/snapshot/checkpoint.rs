use super::{Group, Snapshot};
use std::fmt;
use std::io::{self, Read, Write};
use std::num::NonZeroU128;
use std::sync::Arc;

const VERSION: &[u8; 8] = b"BRCPT001";
const HEADER_LEN: u64 = 8 + 16 + 8;
const DIGEST_LEN: u64 = 32;
const GROUP_HEADER_LEN: u64 = DIGEST_LEN + 8;
const MIN_GROUP_LEN: u64 = GROUP_HEADER_LEN + DIGEST_LEN;

/// A checkpoint refusal without input bytes or an underlying I/O error message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CheckpointError {
    Version,
    Exchange,
    Length,
    Order,
    EmptyGroup,
    TrailingData,
    Allocation,
    Read,
    Write,
    ReusedExchange,
}

impl fmt::Display for CheckpointError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Version => "unknown outgoing checkpoint version",
            Self::Exchange => "zero outgoing checkpoint exchange identity",
            Self::Length => "impossible outgoing checkpoint length",
            Self::Order => "noncanonical outgoing checkpoint order",
            Self::EmptyGroup => "empty outgoing checkpoint group",
            Self::TrailingData => "trailing outgoing checkpoint data",
            Self::Allocation => "cannot allocate outgoing checkpoint data",
            Self::Read => "cannot read outgoing checkpoint",
            Self::Write => "cannot write outgoing checkpoint",
            Self::ReusedExchange => "reused outgoing checkpoint exchange identity",
        })
    }
}

impl std::error::Error for CheckpointError {}

impl Snapshot {
    /// Exact length of the digest-only payload, with no outer evidence header.
    pub fn checkpoint_len(&self) -> Result<u64, CheckpointError> {
        self.groups.iter().try_fold(HEADER_LEN, |len, group| {
            let entries = count(group.entries.len())?;
            len.checked_add(GROUP_HEADER_LEN)
                .and_then(|len| len.checked_add(entries.checked_mul(DIGEST_LEN)?))
                .ok_or(CheckpointError::Length)
        })
    }

    /// Write the canonical payload. Buffer the writer if it would otherwise issue a syscall
    /// per digest. The caller owns any framing, integrity check and file synchronization.
    pub fn write_checkpoint(&self, mut writer: impl Write) -> Result<(), CheckpointError> {
        self.checkpoint_len()?;
        let mut write = |bytes: &[u8]| writer.write_all(bytes).map_err(|_| CheckpointError::Write);
        write(VERSION)?;
        write(&self.exchange.get().to_be_bytes())?;
        write(&count(self.groups.len())?.to_le_bytes())?;
        for group in &self.groups {
            write(&group.key)?;
            write(&count(group.entries.len())?.to_le_bytes())?;
            for entry in group.entries.iter() {
                write(entry)?;
            }
        }
        Ok(())
    }

    /// Read one exact payload from a reader positioned at its start and ending at its end.
    /// The caller checks any outer evidence header, bounds the payload size and verifies its
    /// integrity separately. The reader advances by at most `length` plus a one-byte EOF probe.
    pub fn read_checkpoint(mut reader: impl Read, length: u64) -> Result<Self, CheckpointError> {
        if length < HEADER_LEN {
            return Err(CheckpointError::Length);
        }
        let mut bounded = reader.by_ref().take(length);
        if read::<8>(&mut bounded)? != *VERSION {
            return Err(CheckpointError::Version);
        }
        let exchange = NonZeroU128::new(u128::from_be_bytes(read(&mut bounded)?))
            .ok_or(CheckpointError::Exchange)?;
        let group_count = u64::from_le_bytes(read(&mut bounded)?);
        let mut minimum = group_count
            .checked_mul(MIN_GROUP_LEN)
            .filter(|minimum| *minimum <= bounded.limit())
            .ok_or(CheckpointError::Length)?;

        let mut groups: Vec<Group> = Vec::new();
        for _ in 0..group_count {
            minimum -= MIN_GROUP_LEN;
            let key = read(&mut bounded)?;
            if groups.last().is_some_and(|group| group.key >= key) {
                return Err(CheckpointError::Order);
            }
            let entry_count = u64::from_le_bytes(read(&mut bounded)?);
            if entry_count == 0 {
                return Err(CheckpointError::EmptyGroup);
            }
            entry_count
                .checked_mul(DIGEST_LEN)
                .and_then(|bytes| bytes.checked_add(minimum))
                .filter(|required| *required <= bounded.limit())
                .ok_or(CheckpointError::Length)?;

            // Grow only for bytes actually read, even if the caller overstates the length.
            let mut entries = Vec::new();
            for _ in 0..entry_count {
                let entry = read(&mut bounded)?;
                if entries.last().is_some_and(|last| *last >= entry) {
                    return Err(CheckpointError::Order);
                }
                push(&mut entries, entry)?;
            }
            push(&mut groups, Group::new(key, Arc::new(entries)))?;
        }
        if bounded.limit() != 0 {
            return Err(CheckpointError::TrailingData);
        }
        loop {
            match reader.read(&mut [0]) {
                Ok(0) => break,
                Ok(_) => return Err(CheckpointError::TrailingData),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return Err(CheckpointError::Read),
            }
        }
        Ok(Self::from_groups(exchange, groups))
    }
}

fn count(len: usize) -> Result<u64, CheckpointError> {
    u64::try_from(len).map_err(|_| CheckpointError::Length)
}

fn read<const N: usize>(reader: &mut impl Read) -> Result<[u8; N], CheckpointError> {
    let mut bytes = [0; N];
    reader
        .read_exact(&mut bytes)
        .map_err(|_| CheckpointError::Read)?;
    Ok(bytes)
}

fn push<T>(values: &mut Vec<T>, value: T) -> Result<(), CheckpointError> {
    values
        .try_reserve(1)
        .map_err(|_| CheckpointError::Allocation)?;
    values.push(value);
    Ok(())
}

#[cfg(test)]
mod tests;
