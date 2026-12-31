//! The pictures and files of a message. A long chat has more of them than fit in memory, so one
//! can stand for bytes that are fetched only when its row is stored.

use std::fmt;
use std::io;
use std::sync::Arc;

use broca_session_store::codec::hex;
use sha2::{Digest, Sha256};

/// The bytes of a picture or file that a message shows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Medium {
    /// The file part, or the tool part whose result holds the attachment.
    pub part: String,
    /// The attachment's id in that tool part. `None` for a file part.
    pub attachment: Option<String>,
    pub mime: String,
    pub bytes: MediumBytes,
}

/// Reads the bytes with the lowercase hex SHA-256 digest it is given.
pub type Fetch = Arc<dyn Fn(&str) -> io::Result<Vec<u8>> + Send + Sync>;

/// Bytes in memory, the name by which they are fetched, or only the name of bytes that are gone.
/// Two are equal when they stand for the same bytes.
#[derive(Clone)]
pub struct MediumBytes(Bytes);

#[derive(Clone)]
enum Bytes {
    Held(Arc<Vec<u8>>),
    Named {
        sha256: Arc<str>,
        size: u64,
        fetch: Fetch,
    },
    Gone {
        sha256: Arc<str>,
        size: u64,
    },
}

impl From<Vec<u8>> for MediumBytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self(Bytes::Held(Arc::new(bytes)))
    }
}

impl MediumBytes {
    /// `size` bytes with the lowercase hex digest `sha256`, which `fetch` reads each time they
    /// are needed: when a row is stored, and once before that for a picture whose width or
    /// height isn't known.
    pub fn fetched(sha256: impl Into<Arc<str>>, size: u64, fetch: Fetch) -> Self {
        Self(Bytes::Named {
            sha256: sha256.into(),
            size,
            fetch,
        })
    }

    /// The `size` bytes with the lowercase hex digest `sha256`, which nobody has any more, for
    /// example because somebody deleted the harness's own file. The message keeps the reference and
    /// is stored without them. For bytes that can't be read right now, use
    /// [`MediumBytes::fetched`], whose error stops the conversion: a message stored without its
    /// picture never gets it back.
    pub fn gone(sha256: impl Into<Arc<str>>, size: u64) -> Self {
        Self(Bytes::Gone {
            sha256: sha256.into(),
            size,
        })
    }

    pub fn is_gone(&self) -> bool {
        matches!(self.0, Bytes::Gone { .. })
    }

    pub fn size(&self) -> u64 {
        match &self.0 {
            Bytes::Held(bytes) => bytes.len() as u64,
            Bytes::Named { size, .. } | Bytes::Gone { size, .. } => *size,
        }
    }

    /// The digest in lowercase hex.
    pub fn sha256(&self) -> String {
        match &self.0 {
            Bytes::Held(bytes) => hex(&Sha256::digest(bytes.as_slice())),
            Bytes::Named { sha256, .. } | Bytes::Gone { sha256, .. } => sha256.to_string(),
        }
    }

    /// The bytes. Fetched ones are checked against their size and digest and not kept.
    pub fn read(&self) -> io::Result<Arc<Vec<u8>>> {
        match &self.0 {
            Bytes::Held(bytes) => Ok(Arc::clone(bytes)),
            Bytes::Named {
                sha256,
                size,
                fetch,
            } => {
                let bytes = fetch(sha256)?;
                if bytes.len() as u64 != *size || hex(&Sha256::digest(&bytes)) != **sha256 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "the fetched bytes have another size or digest",
                    ));
                }
                Ok(Arc::new(bytes))
            }
            Bytes::Gone { .. } => Err(io::Error::new(
                io::ErrorKind::NotFound,
                "nobody has the bytes any more",
            )),
        }
    }
}

impl PartialEq for MediumBytes {
    fn eq(&self, other: &Self) -> bool {
        if let (Bytes::Held(one), Bytes::Held(other)) = (&self.0, &other.0) {
            return one == other;
        }
        self.size() == other.size() && self.sha256() == other.sha256()
    }
}

impl Eq for MediumBytes {}

impl fmt::Debug for MediumBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} bytes with digest {}", self.size(), self.sha256())
    }
}
