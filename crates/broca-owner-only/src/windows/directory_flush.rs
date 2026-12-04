use super::{extended_path, Handle};
use std::{io, path::Path, ptr};
use windows_sys::Win32::{
    Foundation::{
        ERROR_INVALID_FUNCTION, ERROR_NOT_SUPPORTED, GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE,
    },
    Storage::FileSystem::{
        CreateFileW, FlushFileBuffers, GetVolumeInformationByHandleW, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
    },
};

/// Flushes the names created, renamed or removed in a directory on NTFS. Returns `true` after a
/// successful flush, or `false` when the filesystem does not support a directory flush.
pub fn flush_directory(path: &Path) -> io::Result<bool> {
    let name = extended_path(path)?;
    // SAFETY: name is NUL-terminated UTF-16. The optional security and template pointers are null.
    let handle = unsafe {
        CreateFileW(
            name.as_ptr(),
            GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS,
            ptr::null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    let handle = Handle(handle);

    let mut filesystem = [0; 261];
    // SAFETY: handle stays open and the only requested output fits the supplied buffer.
    let queried = unsafe {
        GetVolumeInformationByHandleW(
            handle.0,
            ptr::null_mut(),
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            filesystem.as_mut_ptr(),
            filesystem.len() as u32,
        )
    };
    if queried == 0 {
        return skip_if_unsupported(io::Error::last_os_error());
    }

    let name_len = filesystem
        .iter()
        .position(|&unit| unit == 0)
        .unwrap_or(filesystem.len());
    flush_for_filesystem(&filesystem[..name_len], || flush_handle(handle.0))
}

fn flush_for_filesystem(
    filesystem: &[u16],
    flush: impl FnOnce() -> io::Result<()>,
) -> io::Result<bool> {
    // Windows documents directory-entry flushes only for NTFS (MS-FSA §2.1.5.7).
    if filesystem != [b'N' as u16, b'T' as u16, b'F' as u16, b'S' as u16] {
        return Ok(false);
    }
    match flush() {
        Ok(()) => Ok(true),
        Err(error) => skip_if_unsupported(error),
    }
}

fn skip_if_unsupported(error: io::Error) -> io::Result<bool> {
    match error.raw_os_error().map(|code| code as u32) {
        Some(ERROR_INVALID_FUNCTION | ERROR_NOT_SUPPORTED) => Ok(false),
        _ => Err(error),
    }
}

fn flush_handle(handle: HANDLE) -> io::Result<()> {
    // SAFETY: a HANDLE is passed by value; Windows checks its validity.
    if unsafe { FlushFileBuffers(handle) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use windows_sys::Win32::Foundation::ERROR_INVALID_HANDLE;

    #[test]
    fn flush_directory_flushes_a_real_ntfs_directory() {
        let path = std::env::temp_dir().join(format!("broca-dir-flush-{}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        let flushed = flush_directory(&path);
        std::fs::remove_dir(&path).unwrap();
        assert!(
            flushed.unwrap(),
            "the Windows test volume must support a directory flush"
        );
    }

    #[test]
    fn flush_directory_skips_other_filesystems() {
        let ntfs: Vec<_> = "NTFS".encode_utf16().collect();
        let fat: Vec<_> = "FAT32".encode_utf16().collect();
        // The NTFS control distinguishes filesystem selection from an unconditional no-op.
        assert!(flush_for_filesystem(&ntfs, || Ok(())).unwrap());
        assert!(!flush_for_filesystem(&fat, || panic!("FAT32 must not attempt a flush")).unwrap());
    }

    #[test]
    fn flush_directory_propagates_ntfs_flush_failure() {
        let ntfs: Vec<_> = "NTFS".encode_utf16().collect();
        let error = flush_for_filesystem(&ntfs, || flush_handle(ptr::null_mut())).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(ERROR_INVALID_HANDLE as i32));
        for unsupported in [ERROR_INVALID_FUNCTION, ERROR_NOT_SUPPORTED] {
            assert!(
                !flush_for_filesystem(&ntfs, || Err(io::Error::from_raw_os_error(
                    unsupported as i32
                )))
                .unwrap()
            );
        }
    }
}
