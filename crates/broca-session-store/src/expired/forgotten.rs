use super::{sync_dir, Error, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::Mutex;

const NAME: &str = "forgotten";

/// Highest deletion sequence retired in this root. An absent file means none have been retired;
/// an unreadable file can't prove that an older generation is safe to use again.
pub fn forgotten(root: &Path) -> Result<Option<u64>, Error> {
    let path = root.join(NAME);
    match std::fs::symlink_metadata(&path) {
        Ok(meta) if meta.is_file() => {}
        Ok(_) => return Err(Error::Damaged("forgotten is not a file".into())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(17)
        .read_to_end(&mut bytes)?;
    let Ok(bytes) = <[u8; 16]>::try_from(bytes.as_slice()) else {
        return Err(Error::Damaged(
            "forgotten does not have one complete counter".into(),
        ));
    };
    let (value, check) = bytes.split_at(8);
    let value = u64::from_le_bytes(value.try_into().expect("eight-byte number"));
    let check = u64::from_le_bytes(check.try_into().expect("eight-byte complement"));
    if value == 0 || check != !value {
        return Err(Error::Damaged("forgotten counter check".into()));
    }
    Ok(Some(value))
}

/// Durably records a batch's highest sequence before any of its markers are removed. A second
/// call can raise it but never lower it. The daemon owns the root exclusively across processes;
/// serialize its writer threads so concurrent releases cannot put back an earlier value.
pub fn raise_forgotten(root: &Path, sequence: u64) -> Result<u64, Error> {
    static WRITER: Mutex<()> = Mutex::new(());
    let _writer = WRITER
        .lock()
        .map_err(|_| Error::Damaged("forgotten writer".into()))?;
    let previous = forgotten(root)?.unwrap_or(0);
    if previous >= sequence {
        // A previous attempt could have renamed the file but failed to sync its directory.
        sync_dir(root)?;
        return Ok(previous);
    }
    let temp = root.join(".forgotten.tmp");
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temp)?;
    file.write_all(&sequence.to_le_bytes())?;
    file.write_all(&(!sequence).to_le_bytes())?;
    crate::durable::sync(&file)?;
    drop(file);
    std::fs::rename(temp, root.join(NAME))?;
    sync_dir(root)?;
    Ok(sequence)
}
