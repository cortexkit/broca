//! The text forms of a part's reference: which session it names, and which state of it.
//!
//! Each form starts with its own version. A version this build doesn't know is refused as
//! unsupported: a later build may give the same digits another meaning.

use sha2::{Digest as _, Sha256};

use super::{PartError, PartRef};
use crate::backend::SessionAddr;
use crate::codec::{hex, Id128, Message as _};
use crate::head::{Head, SessionTriple};

const LOCATOR: &str = "p1";
const POSITION: &str = "s1";
/// A session's address: 16 hex digits.
const ADDRESS_LEN: usize = 16;
const IDENTITY_LEN: usize = 64;
const INCARNATION_LEN: usize = 32;

/// The session a reference is into, without which state of it: what the reference's locator and
/// incarnation say.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartSession {
    addr: SessionAddr,
    /// The digest of the session's whole identity, as [`identity`] makes it.
    identity: String,
    incarnation: String,
}

impl PartSession {
    /// Reads the two texts. The address becomes part of a file path, so only text this library
    /// could have written gets that far.
    pub fn of(locator: &str, incarnation: &str) -> Result<Self, PartError> {
        let (addr, identity) = versioned(locator, LOCATOR)?
            .split_once('.')
            .filter(|(addr, identity)| is_hex(addr, ADDRESS_LEN) && is_hex(identity, IDENTITY_LEN))
            .ok_or(PartError::Mismatch)?;
        if !is_hex(incarnation, INCARNATION_LEN) {
            return Err(PartError::Mismatch);
        }
        Ok(Self {
            addr: SessionAddr(addr.to_owned()),
            identity: identity.to_owned(),
            incarnation: incarnation.to_owned(),
        })
    }

    /// The locator of a part in the session of `triple` at `addr`.
    pub fn locator(addr: &SessionAddr, triple: &SessionTriple) -> String {
        format!("{LOCATOR}.{}.{}", addr.0, identity(triple))
    }

    /// The address that `locator` names. A locator alone doesn't say which session was at that
    /// address, so compare it with [`Self::locator`] of the one found there.
    pub fn addr_in(locator: &str) -> Result<SessionAddr, PartError> {
        let any_incarnation = "0".repeat(INCARNATION_LEN);
        Self::of(locator, &any_incarnation).map(|part| part.addr)
    }

    pub fn addr(&self) -> &SessionAddr {
        &self.addr
    }

    /// The session's incarnation in lowercase hex.
    pub fn incarnation(&self) -> &str {
        &self.incarnation
    }

    /// Whether the session is `triple`'s, not another one whose address collides with it.
    pub fn is_of(&self, triple: &SessionTriple) -> bool {
        self.identity == identity(triple)
    }
}

/// What a reference's texts name.
pub(super) struct Names {
    pub(super) addr: SessionAddr,
    /// The digest of the session's whole identity, as [`identity`] makes it.
    pub(super) identity: String,
    pub(super) incarnation: String,
    /// The seq that stands for the part's exact state.
    pub(super) seq: u64,
}

impl Names {
    /// Reads the three texts.
    pub(super) fn of(part: &PartRef) -> Result<Self, PartError> {
        let PartSession {
            addr,
            identity,
            incarnation,
        } = PartSession::of(&part.locator, &part.incarnation)?;
        let seq = super::super::read::canonical_u64(versioned(&part.position, POSITION)?)
            .ok_or(PartError::Mismatch)?;
        Ok(Self {
            addr,
            identity,
            incarnation,
            seq,
        })
    }
}

/// The text after `text`'s version, which must be `known`.
fn versioned<'a>(text: &'a str, known: &str) -> Result<&'a str, PartError> {
    match text.split_once('.') {
        Some((version, rest)) if version == known => Ok(rest),
        _ => Err(PartError::Unsupported),
    }
}

fn is_hex(text: &str, len: usize) -> bool {
    text.len() == len
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Which session a head belongs to, without saying it: the project root is a path, and it must
/// not leave the store. The digest tells apart two sessions whose addresses collide.
pub(super) fn identity(triple: &SessionTriple) -> String {
    hex(&Sha256::digest(triple.encode()))
}

pub(super) fn locator(addr: &SessionAddr, head: &Head) -> String {
    PartSession::locator(addr, &head.triple)
}

pub(super) fn incarnation(id: &Id128) -> String {
    hex(&id.0)
}

pub(super) fn position(seq: u64) -> String {
    format!("{POSITION}.{seq}")
}
