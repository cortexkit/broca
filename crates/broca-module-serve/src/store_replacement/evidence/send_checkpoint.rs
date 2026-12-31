use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::num::NonZeroU128;
use std::path::{Path, PathBuf};

use broca_module::store_status::outgoing::{Fingerprints, Snapshot};
use broca_records::part_names::is_address;
use broca_session_store::backend::SessionAddr;
use broca_session_store::durable::{sync, sync_dir};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::super::{paths, tree};
use super::files::metadata;
use super::model::{is_digest, ExchangeIntent};
use super::return_owner::{self, Identity, Stamp};
use super::send_pointer::{list_dir, PublishedPointer};
use super::{io_stopped, CheckResult, Evidence, StateRootLock, TransactionBinding, DAMAGED};

#[cfg(test)]
use super::super::transaction_tests::at;

const VERSION: u8 = 1;
const HEADER_LEN: u64 = 32;
// Even an empty receipt list has a 32-byte header: version, exchange ID and group count.
const MIN_FILE_LEN: u64 = HEADER_LEN + 32;
const MAX_FILE_LEN: u64 = 256 * 1024 * 1024;
type DigestBytes = [u8; 32];

/// A durable class is leaving during placement or undo.
#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SendCheckpointDirection {
    Place,
    Undo,
}

/// The caller must supply the latest predecessor seal retained in persistent state.
/// Staging cannot tell whether an earlier valid seal, or `FirstExchange`, is stale.
pub enum SendCheckpointPredecessor<'lock> {
    FirstExchange,
    Previous(&'lock VerifiedSendCheckpoint<'lock>),
}

/// Inputs shared by staging and by the separate binding recheck.
pub struct SendCheckpointExchange<'a> {
    pub binding: &'a TransactionBinding,
    pub direction: SendCheckpointDirection,
    pub outgoing_digest: Option<&'a str>,
    pub candidate_digest: Option<&'a str>,
    pub exchange: NonZeroU128,
    pub predecessor: SendCheckpointPredecessor<'a>,
}

/// The complete inventory from one verified read of the outgoing class, not the incoming
/// binding's address list. Keep the batch entry even for a chat with no accepted send IDs.
pub struct OutgoingSendInventory<'a> {
    pub published: &'a [SessionAddr],
    pub headless: &'a [SessionAddr],
    pub marked: &'a [SessionAddr],
    pub batches: BTreeMap<SessionAddr, Fingerprints>,
}

/// The journal can retain this small seal without retaining any names or paths.
/// Deserializing it does not verify the file or establish that the seal is authoritative.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SendCheckpointSeal {
    version: u8,
    #[serde(with = "exchange_hex")]
    exchange: NonZeroU128,
    #[serde(deserialize_with = "required_previous")]
    previous: Option<Previous>,
    #[serde(with = "digest_hex")]
    addresses: DigestBytes,
    length: u64,
    #[serde(with = "digest_hex")]
    sha256: DigestBytes,
    #[serde(with = "digest_hex")]
    binding: DigestBytes,
}

impl SendCheckpointSeal {
    pub(super) fn validate(&self) -> CheckResult<()> {
        if self.version != VERSION
            || !(MIN_FILE_LEN..=MAX_FILE_LEN).contains(&self.length)
            || self.previous_id() == Some(self.exchange)
        {
            return Err(DAMAGED);
        }
        Ok(())
    }

    pub(in crate::store_replacement) fn exchange(&self) -> NonZeroU128 {
        self.exchange
    }

    pub(in crate::store_replacement) fn previous_id(&self) -> Option<NonZeroU128> {
        self.previous.as_ref().map(|previous| previous.exchange)
    }

    pub(super) fn follows_pointer(&self, current: Option<&PublishedPointer>) -> CheckResult<bool> {
        Ok(current.map(PublishedPointer::predecessor).transpose()? == self.previous)
    }

    pub(super) fn follows_forward(&self, forward: &Self) -> CheckResult<bool> {
        let Some(previous) = &self.previous else {
            return Ok(false);
        };
        if previous.expired {
            // After publication only the forward seal survives; the pointer gate checked
            // the digest of the short file before replacing it.
            Ok(previous.exchange == forward.exchange)
        } else {
            Ok(*previous == Previous::of(forward)?)
        }
    }

    pub(super) fn follows_expired(&self) -> bool {
        self.previous
            .as_ref()
            .is_some_and(|previous| previous.expired)
    }

    #[cfg(test)]
    pub(in crate::store_replacement) fn fixture() -> Self {
        Self {
            version: VERSION,
            exchange: NonZeroU128::MIN,
            previous: None,
            addresses: [0; 32],
            length: MIN_FILE_LEN,
            sha256: [0; 32],
            binding: [0; 32],
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Previous {
    #[serde(with = "exchange_hex")]
    exchange: NonZeroU128,
    #[serde(with = "digest_hex")]
    commitment: DigestBytes,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    expired: bool,
}

impl Previous {
    pub(super) fn of(seal: &SendCheckpointSeal) -> CheckResult<Self> {
        let mut hash = Sha256::new();
        hash.update(b"broca/outgoing-checkpoint/predecessor/v1\0");
        serde_json::to_writer(&mut hash, seal).map_err(|_| DAMAGED)?;
        Ok(Self {
            exchange: seal.exchange,
            commitment: hash.finalize().into(),
            expired: false,
        })
    }

    pub(super) fn expired(exchange: NonZeroU128, bytes: &[u8]) -> Self {
        Self {
            exchange,
            commitment: Sha256::digest(bytes).into(),
            expired: true,
        }
    }
}

fn required_previous<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Previous>, D::Error> {
    Option::deserialize(d)
}

struct SealBinding {
    previous: Option<Previous>,
    addresses: DigestBytes,
    digest: DigestBytes,
}

/// A strictly reopened checkpoint. It binds a predecessor to its locked, resolved root;
/// it does not authorize an exchange or acceptance of a send.
pub struct VerifiedSendCheckpoint<'lock> {
    _lock: &'lock StateRootLock,
    root: PathBuf,
    previous: Previous,
    snapshot: Snapshot,
}

#[cfg(test)]
impl VerifiedSendCheckpoint<'_> {
    pub(in crate::store_replacement) fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }
}

impl<'lock> Evidence<'lock> {
    /// Stage a digest-only checkpoint before an exchange. Supply one complete verified read of
    /// the outgoing class under this lock, with each batch under the address it was read from.
    /// Verify that a class reported absent is absent. This operation does not reread either tree
    /// and cannot see a chat missing from both the list and the map, or a misfiled batch.
    /// For Place, reopen the predecessor from the committed state-root pointer, not a file listing.
    /// The checkpoint covers accepted send IDs, not `session.user_command` or `session.fork_ask`.
    pub fn stage_send_checkpoint(
        &self,
        exchange: &SendCheckpointExchange<'_>,
        inventory: OutgoingSendInventory<'_>,
    ) -> CheckResult<SendCheckpointSeal> {
        let binding = self.inventory_binding(exchange, inventory.published)?;
        if !inventory.headless.is_empty()
            || (!inventory.marked.is_empty()
                && !matches!(exchange.direction, SendCheckpointDirection::Undo))
        {
            return Err(DAMAGED);
        }
        let mut covered: Vec<_> = inventory.batches.keys().chain(inventory.marked).collect();
        covered.sort_unstable();
        if !covered.into_iter().eq(inventory.published) {
            return Err(DAMAGED);
        }
        let current = Snapshot::for_exchange(exchange.exchange, inventory.batches.into_values())
            .with_unknown_addresses(inventory.marked.iter().map(|addr| addr.0.as_str()));
        let snapshot = match exchange.predecessor {
            SendCheckpointPredecessor::FirstExchange => current,
            SendCheckpointPredecessor::Previous(previous) if !previous.previous.expired => {
                previous.snapshot.union(&current).map_err(|_| DAMAGED)?
            }
            SendCheckpointPredecessor::Previous(_) => current,
        };
        let length = file_length(snapshot.checkpoint_len().map_err(|_| DAMAGED)?)?;
        let names = Names::new(self.root(), exchange.exchange)?;
        names.stage(self.root(), &snapshot, length, binding)
    }

    /// Check the current exchange's full binding against its retained seal without publishing or
    /// opening a file. The published addresses must come from the verified outgoing inventory.
    pub fn recheck_send_checkpoint_binding(
        &self,
        seal: &SendCheckpointSeal,
        exchange: &SendCheckpointExchange<'_>,
        published: &[SessionAddr],
    ) -> CheckResult<()> {
        seal.validate()?;
        let expected = self.inventory_binding(exchange, published)?;
        if seal.exchange != exchange.exchange
            || seal.binding != expected.digest
            || seal.previous != expected.previous
            || seal.addresses != expected.addresses
        {
            return Err(DAMAGED);
        }
        Ok(())
    }

    /// The exchange intent fixes both trees and the seal commits to the original inventory.
    /// Recompute their joint binding without reopening either class as a store.
    pub fn check_place_checkpoint(
        &self,
        transaction: &TransactionBinding,
        intent: &ExchangeIntent,
    ) -> CheckResult<()> {
        self.check_exchange_checkpoint(
            transaction,
            &intent.send_checkpoint,
            SendCheckpointDirection::Place,
            intent.old_digest.as_deref(),
            Some(&intent.candidate_digest),
        )
    }

    pub fn check_exchange_checkpoint(
        &self,
        transaction: &TransactionBinding,
        seal: &SendCheckpointSeal,
        direction: SendCheckpointDirection,
        outgoing: Option<&str>,
        settled: Option<&str>,
    ) -> CheckResult<()> {
        self.check_binding(transaction)?;
        let expected = binding_digest(
            transaction,
            direction,
            outgoing,
            settled,
            &seal.previous,
            &seal.addresses,
            seal.exchange,
        )?;
        if expected != seal.binding {
            return Err(DAMAGED);
        }
        self.reopen_send_checkpoint(seal).map_err(|_| DAMAGED)?;
        Ok(())
    }

    /// Reopen only by the caller's authoritative seal. The original service folder and binding
    /// inputs need not survive. A missing or incomplete checkpoint is an error, not empty proof.
    pub fn reopen_send_checkpoint(
        &self,
        seal: &SendCheckpointSeal,
    ) -> CheckResult<VerifiedSendCheckpoint<'lock>> {
        self.check_root()?;
        let snapshot = reopen_at(self.root(), seal)?;
        Ok(VerifiedSendCheckpoint {
            _lock: self.lock,
            root: self.root().to_owned(),
            previous: Previous::of(seal)?,
            snapshot,
        })
    }

    pub(in crate::store_replacement) fn reopen_send_predecessor(
        &self,
        pointer: &PublishedPointer,
    ) -> CheckResult<VerifiedSendCheckpoint<'lock>> {
        self.check_root()?;
        Ok(VerifiedSendCheckpoint {
            _lock: self.lock,
            root: self.root().to_owned(),
            previous: pointer.predecessor()?,
            snapshot: pointer.snapshot(self.root())?,
        })
    }

    fn inventory_binding(
        &self,
        exchange: &SendCheckpointExchange<'_>,
        published: &[SessionAddr],
    ) -> CheckResult<SealBinding> {
        self.check_private_folder()?;
        exchange.binding.validate()?;
        self.check_binding(exchange.binding)?;
        let (outgoing, candidate) = (exchange.outgoing_digest, exchange.candidate_digest);
        let required = match exchange.direction {
            SendCheckpointDirection::Place => (exchange.binding.original_present, true),
            SendCheckpointDirection::Undo => (true, exchange.binding.original_present),
        };
        if (outgoing.is_some(), candidate.is_some()) != required
            || [outgoing, candidate]
                .into_iter()
                .flatten()
                .any(|d| !is_digest(d))
            || (outgoing.is_none() && !published.is_empty())
            || published.iter().any(|a| !is_address(&a.0))
            || published.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(DAMAGED);
        }
        let previous = match exchange.predecessor {
            SendCheckpointPredecessor::FirstExchange => None,
            SendCheckpointPredecessor::Previous(previous) => {
                if previous.root != self.root() || previous.previous.exchange == exchange.exchange {
                    return Err(DAMAGED);
                }
                Some(previous.previous.clone())
            }
        };
        seal_binding(exchange, previous, published)
    }
}

pub(super) fn reopen_at(root: &Path, seal: &SendCheckpointSeal) -> CheckResult<Snapshot> {
    #[cfg(test)]
    at("reopen named send checkpoint")?;
    seal.validate()?;
    let names = Names::new(root, seal.exchange)?;
    let (file, _) = names.single_committed()?;
    reopen(&file, seal)
}

fn seal_binding(
    exchange: &SendCheckpointExchange<'_>,
    previous: Option<Previous>,
    published: &[SessionAddr],
) -> CheckResult<SealBinding> {
    let mut hash = Sha256::new();
    hash.update(b"broca/outgoing-checkpoint/addresses/v1\0");
    hash.update((published.len() as u64).to_be_bytes());
    for addr in published {
        hash.update((addr.0.len() as u64).to_be_bytes());
        hash.update(addr.0.as_bytes());
    }
    let addresses = hash.finalize().into();
    let digest = binding_digest(
        exchange.binding,
        exchange.direction,
        exchange.outgoing_digest,
        exchange.candidate_digest,
        &previous,
        &addresses,
        exchange.exchange,
    )?;
    Ok(SealBinding {
        previous,
        addresses,
        digest,
    })
}

fn binding_digest(
    transaction: &TransactionBinding,
    direction: SendCheckpointDirection,
    outgoing: Option<&str>,
    candidate: Option<&str>,
    previous: &Option<Previous>,
    addresses: &DigestBytes,
    exchange: NonZeroU128,
) -> CheckResult<DigestBytes> {
    let mut hash = Sha256::new();
    hash.update(b"broca/outgoing-checkpoint/v1\0");
    serde_json::to_writer(
        &mut hash,
        &(
            transaction,
            direction,
            outgoing,
            candidate,
            previous,
            addresses,
            format!("{:032x}", exchange.get()),
        ),
    )
    .map_err(|_| DAMAGED)?;
    Ok(hash.finalize().into())
}

fn file_length(payload_length: u64) -> CheckResult<u64> {
    payload_length
        .checked_add(HEADER_LEN)
        .filter(|length| *length <= MAX_FILE_LEN)
        .ok_or(DAMAGED)
}

struct Names {
    directory: PathBuf,
    temporary: PathBuf,
    committed: PathBuf,
    volume: u64,
}

impl Names {
    fn new(root: &Path, exchange: NonZeroU128) -> CheckResult<Self> {
        let directory = list_dir(root)?;
        let name = format!("{:032x}", exchange.get());
        Ok(Self {
            temporary: directory.join(format!("{name}.tmp")),
            committed: directory.join(format!("{name}.bin")),
            directory,
            volume: paths::identity(root)?.0,
        })
    }

    fn open_if_present(&self, path: &Path) -> CheckResult<Option<(File, Stamp)>> {
        if metadata(path)?.is_none() {
            return Ok(None);
        }
        return_owner::open(path, self.volume).map(Some)
    }

    fn single_committed(&self) -> CheckResult<(File, Stamp)> {
        if metadata(&self.temporary)?.is_some() {
            return Err(paths::UNSAFE_PATH);
        }
        let (file, stamp) = return_owner::open(&self.committed, self.volume)?;
        if stamp.links != 1 {
            return Err(paths::UNSAFE_PATH);
        }
        Ok((file, stamp))
    }

    fn stage(
        &self,
        root: &Path,
        snapshot: &Snapshot,
        length: u64,
        binding: SealBinding,
    ) -> CheckResult<SendCheckpointSeal> {
        if !paths::real_dir(&self.directory)? {
            tree::create_dir(&self.directory)?;
        }
        // The list directory's entry must survive before a pointer can name any file in it.
        sync_dir(root)?;
        let root = &self.directory;
        let temporary = self.open_if_present(&self.temporary)?;
        let committed = self.open_if_present(&self.committed)?;
        match (temporary, committed) {
            (None, None) => self.publish(root, snapshot, length, binding),
            (Some((file, stamp)), None) if stamp.links == 1 => {
                // A temporary alone is not proof; recreate rather than truncating it.
                drop(file);
                fs::remove_file(&self.temporary)?;
                self.publish(root, snapshot, length, binding)
            }
            (None, Some((file, stamp))) if stamp.links == 1 => {
                let seal = compare(&file, snapshot, length, binding)?;
                self.sync_committed(&file, &stamp)?;
                sync_dir(root)?;
                self.require_committed(stamp.id)?;
                Ok(seal)
            }
            (Some((temporary_file, temporary)), Some((file, committed)))
                if committed.links == 2 && committed == temporary =>
            {
                let seal = compare(&file, snapshot, length, binding)?;
                drop(file);
                drop(temporary_file);
                self.finish_link(root, committed.id)?;
                Ok(seal)
            }
            _ => Err(paths::UNSAFE_PATH),
        }
    }

    fn publish(
        &self,
        root: &Path,
        snapshot: &Snapshot,
        length: u64,
        binding: SealBinding,
    ) -> CheckResult<SendCheckpointSeal> {
        let mut file = tree::create_file(&self.temporary)?;
        #[cfg(test)]
        at("send checkpoint temporary created")?;
        let created = return_owner::stamp(&file)?;
        if created.id.0 != self.volume || created.links != 1 {
            return Err(paths::UNSAFE_PATH);
        }
        file.write_all(&binding.digest)?;
        #[cfg(test)]
        at("send checkpoint partial write")?;
        let mut writer = BufWriter::new(&file);
        snapshot
            .write_checkpoint(&mut writer)
            .map_err(|_| DAMAGED)?;
        writer.flush()?;
        drop(writer);
        sync(&file)?;
        drop(file);
        #[cfg(test)]
        at("send checkpoint file synced")?;
        fs::hard_link(&self.temporary, &self.committed)?;
        #[cfg(test)]
        at("send checkpoint linked")?;
        let (_, temporary) = return_owner::open(&self.temporary, self.volume)?;
        let (file, committed) = return_owner::open(&self.committed, self.volume)?;
        if committed.links != 2 || temporary != committed || committed.id != created.id {
            return Err(paths::UNSAFE_PATH);
        }
        let seal = compare(&file, snapshot, length, binding)?;
        drop(file);
        self.finish_link(root, committed.id)?;
        Ok(seal)
    }

    fn finish_link(&self, root: &Path, id: Identity) -> CheckResult<()> {
        // Make the committed link durable before unlinking the other name for the synced file.
        sync_dir(root)?;
        #[cfg(test)]
        at("send checkpoint link synced")?;
        fs::remove_file(&self.temporary)?;
        #[cfg(test)]
        at("send checkpoint temporary unlinked")?;
        sync_dir(root)?;
        #[cfg(test)]
        at("send checkpoint unlink synced")?;
        self.require_committed(id)
    }

    fn require_committed(&self, id: Identity) -> CheckResult<()> {
        if self.single_committed()?.1.id != id {
            return Err(paths::UNSAFE_PATH);
        }
        Ok(())
    }

    #[cfg(unix)]
    fn sync_committed(&self, file: &File, _: &Stamp) -> CheckResult<()> {
        sync(file).map_err(io_stopped)
    }

    #[cfg(windows)]
    fn sync_committed(&self, _: &File, stamp: &Stamp) -> CheckResult<()> {
        use std::os::windows::fs::OpenOptionsExt;

        // FlushFileBuffers needs a write handle. Do not follow a reparse point or flush
        // any file other than the one whose bytes and single link were just verified.
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        let handle = fs::OpenOptions::new()
            .write(true)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&self.committed)?;
        if !super::files::is_regular(&handle.metadata()?) || return_owner::stamp(&handle)? != *stamp
        {
            return Err(paths::UNSAFE_PATH);
        }
        sync(&handle).map_err(io_stopped)
    }
}

fn reopen(file: &File, seal: &SendCheckpointSeal) -> CheckResult<Snapshot> {
    let mut reader = FileBytes::new(file, seal.length)?;
    let mut header = [0; HEADER_LEN as usize];
    reader.read_exact(&mut header)?;
    if header != seal.binding {
        return Err(DAMAGED);
    }
    let snapshot =
        Snapshot::read_checkpoint(&mut reader, seal.length - HEADER_LEN).map_err(|_| DAMAGED)?;
    if reader.finish() != seal.sha256 || snapshot.exchange_id() != seal.exchange {
        return Err(DAMAGED);
    }
    Ok(snapshot)
}

fn compare(
    file: &File,
    snapshot: &Snapshot,
    length: u64,
    binding: SealBinding,
) -> CheckResult<SendCheckpointSeal> {
    let mut reader = FileBytes::new(file, length)?;
    // Compare canonical bytes, including the binding, without loading the file into memory.
    let mut compare = Compare(&mut reader);
    compare.write_all(&binding.digest).map_err(|_| DAMAGED)?;
    snapshot
        .write_checkpoint(&mut compare)
        .map_err(|_| DAMAGED)?;
    if reader.read(&mut [0])? != 0 {
        return Err(DAMAGED);
    }
    Ok(SendCheckpointSeal {
        version: VERSION,
        exchange: snapshot.exchange_id(),
        previous: binding.previous,
        addresses: binding.addresses,
        length,
        sha256: reader.finish(),
        binding: binding.digest,
    })
}

struct FileBytes<'a> {
    reader: BufReader<io::Take<&'a File>>,
    hash: Sha256,
}

impl<'a> FileBytes<'a> {
    fn new(file: &'a File, length: u64) -> CheckResult<Self> {
        if !(MIN_FILE_LEN..=MAX_FILE_LEN).contains(&length) || file.metadata()?.len() != length {
            return Err(DAMAGED);
        }
        Ok(Self {
            // Bound even the buffered reads, leaving room for one trailing-data probe.
            reader: BufReader::new(file.take(length + 1)),
            hash: Sha256::new(),
        })
    }

    fn finish(self) -> DigestBytes {
        self.hash.finalize().into()
    }
}

impl Read for FileBytes<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let len = self.reader.read(buf)?;
        self.hash.update(&buf[..len]);
        Ok(len)
    }
}

struct Compare<'a, R>(&'a mut R);

impl<R: Read> Write for Compare<'_, R> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut actual = [0; 32];
        for expected in buf.chunks(actual.len()) {
            let actual = &mut actual[..expected.len()];
            self.0.read_exact(actual)?;
            if actual != expected {
                return Err(io::ErrorKind::InvalidData.into());
            }
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) mod exchange_hex {
    use super::*;

    pub fn serialize<S: serde::Serializer>(
        id: &NonZeroU128,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&format_args!("{:032x}", id.get()))
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<NonZeroU128, D::Error> {
        let text = String::deserialize(d)?;
        if text.len() == 32 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            if let Some(id) = u128::from_str_radix(&text, 16)
                .ok()
                .and_then(NonZeroU128::new)
            {
                return Ok(id);
            }
        }
        Err(serde::de::Error::custom("invalid checkpoint exchange"))
    }
}

mod digest_hex {
    use super::*;

    pub fn serialize<S: serde::Serializer>(
        digest: &DigestBytes,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&format_args!(
            "{:x}",
            sha2::digest::Output::<Sha256>::from(*digest)
        ))
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<DigestBytes, D::Error> {
        let text = String::deserialize(d)?;
        if !is_digest(&text) {
            return Err(serde::de::Error::custom("invalid checkpoint digest"));
        }
        let mut digest = [0; 32];
        for (byte, offset) in digest.iter_mut().zip((0..text.len()).step_by(2)) {
            *byte = u8::from_str_radix(&text[offset..offset + 2], 16)
                .map_err(|_| serde::de::Error::custom("invalid checkpoint digest"))?;
        }
        Ok(digest)
    }
}

#[cfg(test)]
mod tests;
