//! A SHA-256 that goes on from a state the session door saved, for a stream whose first bytes were
//! discarded: the digest still covers them, but nobody can read them any more.
use broca_records::move_fence::hold::Midstate;
use sha2::digest::generic_array::GenericArray;

const BLOCK: usize = 64;

#[derive(Clone)]
pub(super) struct RunningDigest {
    words: [u32; 8],
    /// The bytes after the last full block.
    tail: Vec<u8>,
    len: u64,
}

impl RunningDigest {
    /// The state before the first byte of a stream.
    pub(super) fn new() -> Self {
        Self {
            words: [
                0x6a09_e667,
                0xbb67_ae85,
                0x3c6e_f372,
                0xa54f_f53a,
                0x510e_527f,
                0x9b05_688c,
                0x1f83_d9ab,
                0x5be0_cd19,
            ],
            tail: Vec::new(),
            len: 0,
        }
    }

    /// The state after `len` bytes, or `None` when `state` isn't one after that many.
    pub(super) fn resume(state: &Midstate, len: u64) -> Option<Self> {
        let chaining = bytes_of(&state.chaining)?;
        let tail = bytes_of(&state.tail)?;
        let chaining: [u8; 32] = chaining.try_into().ok()?;
        if tail.len() as u64 != len % BLOCK as u64 {
            return None;
        }
        let mut words = [0; 8];
        for (word, bytes) in words.iter_mut().zip(chaining.as_chunks::<4>().0) {
            *word = u32::from_be_bytes(*bytes);
        }
        Some(Self { words, tail, len })
    }

    pub(super) fn state(&self) -> Midstate {
        let chaining: Vec<u8> = self
            .words
            .iter()
            .flat_map(|word| word.to_be_bytes())
            .collect();
        Midstate {
            chaining: broca_session_store::codec::hex(&chaining),
            tail: broca_session_store::codec::hex(&self.tail),
        }
    }

    /// How many bytes went in.
    pub(super) fn len(&self) -> u64 {
        self.len
    }

    pub(super) fn update(&mut self, mut bytes: &[u8]) {
        self.len += bytes.len() as u64;
        if !self.tail.is_empty() {
            let take = (BLOCK - self.tail.len()).min(bytes.len());
            self.tail.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.tail.len() < BLOCK {
                return;
            }
            let block = std::mem::take(&mut self.tail);
            compress(&mut self.words, &block);
        }
        let whole = bytes.len() - bytes.len() % BLOCK;
        compress(&mut self.words, &bytes[..whole]);
        self.tail.extend_from_slice(&bytes[whole..]);
    }

    /// The digest of everything so far, in lowercase hex.
    pub(super) fn digest(&self) -> String {
        let mut end = self.clone();
        let mut padding = vec![0x80];
        padding.resize(1 + (2 * BLOCK - 9 - self.tail.len()) % BLOCK, 0);
        padding.extend_from_slice(&(self.len * 8).to_be_bytes());
        end.update(&padding);
        end.state().chaining
    }
}

/// `blocks` holds whole blocks.
fn compress(words: &mut [u32; 8], blocks: &[u8]) {
    for block in blocks.as_chunks::<BLOCK>().0 {
        sha2::compress256(words, &[*GenericArray::from_slice(block)]);
    }
}

fn bytes_of(hex: &str) -> Option<Vec<u8>> {
    let digits = hex
        .chars()
        .map(|digit| digit.to_digit(16).map(|digit| digit as u8))
        .collect::<Option<Vec<_>>>()?;
    let (pairs, odd) = digits.as_chunks::<2>();
    let bytes = || pairs.iter().map(|[high, low]| high << 4 | low).collect();
    odd.is_empty().then(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Against the ordinary SHA-256, whole and gone on with from the state after any prefix.
    #[test]
    fn it_goes_on_from_any_prefix() {
        let bytes: Vec<u8> = (0..300u32).map(|n| (n * 7) as u8).collect();
        for len in [0, 1, 55, 56, 63, 64, 65, 119, 120, 128, 300] {
            let whole = &bytes[..len];
            for at in (0..=len).step_by(5).chain([len]) {
                let mut first = RunningDigest::new();
                first.update(&whole[..at]);
                let mut rest = RunningDigest::resume(&first.state(), at as u64).unwrap();
                rest.update(&whole[at..]);
                assert_eq!(rest.len(), len as u64);
                assert_eq!(
                    rest.digest(),
                    broca_records::move_fence::digest(whole),
                    "{len} bytes, from {at}"
                );
            }
        }
    }

    #[test]
    fn a_state_that_does_not_fit_is_refused() {
        let state = RunningDigest::new().state();
        assert!(RunningDigest::resume(&state, 64).is_some());
        assert!(RunningDigest::resume(&state, 1).is_none());
        for (chaining, tail) in [("ab", ""), ("zz", ""), (&*state.chaining, "abc")] {
            let state = Midstate {
                chaining: chaining.into(),
                tail: tail.into(),
            };
            assert!(RunningDigest::resume(&state, 0).is_none());
        }
    }
}
