use std::fmt;

use crate::codec::{len_payload, DecodeError, DecodeErrorKind, Raw, Value, Wire};
use crate::held::HeldBytes;

/// The opaque agent ID from the session's first opening or the daemon's identity for a request.
/// This type checks only the length. The caller must verify the source of the ID.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OpeningAgentId(Box<str>);

/// Why an agent ID was refused. This error never holds the input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidOpeningAgentId {
    reason: &'static str,
    byte_length: usize,
}

impl fmt::Display for InvalidOpeningAgentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({} bytes)", self.reason, self.byte_length)
    }
}

impl std::error::Error for InvalidOpeningAgentId {}

impl OpeningAgentId {
    /// Accepts any nonempty UTF-8 string of at most 4096 bytes, without changing its bytes.
    pub fn new(id: &str) -> Result<Self, InvalidOpeningAgentId> {
        let byte_length = id.len();
        let reason = match byte_length {
            1..=4096 => return Ok(Self(id.into())),
            0 => "opening agent ID is empty",
            _ => "opening agent ID exceeds 4096 bytes",
        };
        Err(InvalidOpeningAgentId {
            reason,
            byte_length,
        })
    }

    /// The exact bytes of the name, for identity comparison and fingerprinting, not logging.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for OpeningAgentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted opening agent ID>")
    }
}

impl Value for OpeningAgentId {
    const WIRE: Wire = Wire::Len;
    const NAME: &'static str = "OpeningAgentId";

    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.0.as_bytes());
    }

    fn read(raw: Raw<'_>) -> Result<Self, DecodeError> {
        let bytes = len_payload(raw, Self::NAME)?;
        let id = std::str::from_utf8(bytes)
            .map_err(|_| DecodeError::new(Self::NAME, DecodeErrorKind::BadUtf8))?;
        Self::new(id)
            .map_err(|error| DecodeError::new(Self::NAME, DecodeErrorKind::BadValue(error.reason)))
    }
}

impl HeldBytes for OpeningAgentId {
    fn heap_bytes(&self) -> usize {
        self.0.len()
    }
}
