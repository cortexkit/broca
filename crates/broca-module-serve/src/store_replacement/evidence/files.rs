use std::fs::{self, File, Metadata};
use std::io::{self, BufReader, Read, Write};
use std::path::Path;

use broca_owner_only::{is_reparse, OpenOptions};
use broca_session_store::durable::{sync_dir, sync_file};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::{io_stopped, CheckError, CheckResult, DAMAGED};

const VERSION: u32 = 1;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Versioned<T> {
    version: u32,
    data: T,
}

pub(super) fn metadata(path: &Path) -> CheckResult<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(CheckError::NotFinished),
    }
}

pub(super) fn is_real_dir(meta: &Metadata) -> bool {
    meta.is_dir() && !is_reparse(meta)
}

pub(super) fn is_regular(meta: &Metadata) -> bool {
    meta.is_file() && !is_reparse(meta)
}

pub(super) fn regular(path: &Path) -> CheckResult<bool> {
    match metadata(path)? {
        Some(meta) if is_regular(&meta) => Ok(true),
        Some(_) => Err(DAMAGED),
        None => Ok(false),
    }
}

pub(super) enum Bounded {
    Absent,
    Bytes(Vec<u8>),
    TooLong,
}

pub(super) fn read_bounded(path: &Path, max: usize) -> CheckResult<Bounded> {
    if !regular(path)? {
        return Ok(Bounded::Absent);
    }
    read_bounded_file(&File::open(path).map_err(io_stopped)?, max)
}

pub(super) fn read_bounded_file(file: &File, max: usize) -> CheckResult<Bounded> {
    let mut bytes = Vec::new();
    file.take(max as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(io_stopped)?;
    if bytes.len() > max {
        return Ok(Bounded::TooLong);
    }
    Ok(Bounded::Bytes(bytes))
}

pub(super) enum Record<T> {
    Absent,
    Damaged,
    Present(T),
}

pub(super) fn read_record<T: DeserializeOwned>(path: &Path) -> CheckResult<Record<T>> {
    Ok(unversion(read_json::<Versioned<T>>(path)?))
}

pub(super) fn decode_record<T: DeserializeOwned>(bytes: &[u8]) -> Record<T> {
    unversion(serde_json::from_slice(bytes).map_or(Record::Damaged, Record::Present))
}

fn unversion<T>(record: Record<Versioned<T>>) -> Record<T> {
    match record {
        Record::Absent => Record::Absent,
        Record::Present(Versioned {
            version: VERSION,
            data,
        }) => Record::Present(data),
        _ => Record::Damaged,
    }
}

pub(super) fn read_json<T: DeserializeOwned>(path: &Path) -> CheckResult<Record<T>> {
    if !regular(path)? {
        return Ok(Record::Absent);
    }
    let file = File::open(path).map_err(io_stopped)?;
    match serde_json::from_reader(BufReader::new(file)) {
        Ok(data) => Ok(Record::Present(data)),
        Err(error) if error.is_io() => Err(CheckError::NotFinished),
        _ => Ok(Record::Damaged),
    }
}

/// Even an undecodable record can give away that it belongs to another run.
pub(super) fn read_run(path: &Path) -> CheckResult<Option<String>> {
    #[derive(Deserialize)]
    struct Header {
        data: Data,
    }
    #[derive(Deserialize)]
    struct Data {
        binding: Binding,
    }
    #[derive(Deserialize)]
    struct Binding {
        run: String,
    }
    if !regular(path)? {
        return Ok(None);
    }
    let file = File::open(path).map_err(io_stopped)?;
    match serde_json::from_reader::<_, Header>(BufReader::new(file)) {
        Ok(header) => Ok(Some(header.data.binding.run)),
        Err(error) if error.is_io() => Err(CheckError::NotFinished),
        Err(_) => Ok(None),
    }
}

pub(super) fn write_record<T: Serialize>(
    folder: &Path,
    name: &str,
    temporary: &str,
    data: &T,
) -> CheckResult<()> {
    write_json(folder, name, temporary, &encode_record(data)?)
}

pub(super) fn write_json(
    folder: &Path,
    name: &str,
    temporary: &str,
    bytes: &[u8],
) -> CheckResult<()> {
    let committed = folder.join(name);
    regular(&committed)?;
    let temporary = folder.join(temporary);
    write_temp(&temporary, bytes)?;
    #[cfg(test)]
    super::super::transaction_tests::record("temporary synced", name, &temporary)?;
    broca_owner_only::rename(&temporary, &committed).map_err(io_stopped)?;
    #[cfg(test)]
    super::super::transaction_tests::record("record renamed", name, &committed)?;
    // Both rename endpoints are in the same directory.
    sync_dir(folder).map_err(io_stopped)?;
    #[cfg(test)]
    super::super::transaction_tests::record("record synced", name, &committed)?;
    Ok(())
}

pub(super) fn encode_record<T: Serialize>(data: &T) -> CheckResult<Vec<u8>> {
    serde_json::to_vec(&Versioned {
        version: VERSION,
        data,
    })
    .map_err(|_| DAMAGED)
}

pub(super) fn write_temp(path: &Path, bytes: &[u8]) -> CheckResult<()> {
    remove_regular(path)?;
    // Recreate rather than truncating an existing file, which may have other names.
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(io_stopped)?;
    #[cfg(test)]
    super::super::transaction_tests::temporary("temporary created", path)?;
    file.write_all(bytes).map_err(io_stopped)?;
    drop(file);
    #[cfg(test)]
    super::super::transaction_tests::temporary("temporary written", path)?;
    sync_file(path).map_err(io_stopped)
}

pub(super) fn remove_regular(path: &Path) -> CheckResult<()> {
    if regular(path)? {
        fs::remove_file(path).map_err(io_stopped)?;
    }
    Ok(())
}
