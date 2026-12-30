//! The connection pools of a [`ProviderHttpClient`](super::ProviderHttpClient).
//!
//! Reqwest drops a connection that was idle for too long, but it measures that with a clock that
//! stands still while the computer sleeps. In the morning a request would go out over a connection
//! that the provider closed the evening before, and fail, or wait for an answer that can't come.
//! So the pools are opened anew after a sleep. A request that is still on its way keeps the
//! connection it has.

use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use broca_core::clock::SleepAwareInstant;

/// How long the computer has slept when the connections from before aren't used any more. The two
/// clocks that a sleep is read from drift apart by a few seconds a day, so once in a while the
/// pools are opened anew without a sleep. That costs a request one more handshake.
const SLEPT_TOO_LONG: Duration = Duration::from_secs(5);

type Builder = Box<dyn Fn() -> reqwest::ClientBuilder + Send + Sync>;

/// The two clients that a request can take, each with its own connections.
#[derive(Clone)]
struct Pair {
    /// Every host except `api.anthropic.com`. No response decoding and no `accept-encoding`.
    identity: reqwest::Client,
    /// `api.anthropic.com` only. Decodes gzip, deflate, brotli and zstd responses as they stream.
    decoding: reqwest::Client,
    opened: SleepAwareInstant,
}

pub(super) struct HttpPools {
    builder: Builder,
    plain: Mutex<Pair>,
    /// The pools of journaled model requests, opened for the first of them.
    journaled: Mutex<Option<Pair>>,
}

impl std::fmt::Debug for HttpPools {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("HttpPools").finish_non_exhaustive()
    }
}

impl HttpPools {
    pub(super) fn new(
        builder: impl Fn() -> reqwest::ClientBuilder + Send + Sync + 'static,
    ) -> Self {
        Self {
            plain: Mutex::new(Pair::open(&builder)),
            journaled: Mutex::default(),
            builder: Box::new(builder),
        }
    }

    /// Pools whose plain requests go out over `client` until the computer sleeps.
    #[cfg(test)]
    pub(super) fn of_client(
        client: reqwest::Client,
        builder: impl Fn() -> reqwest::ClientBuilder + Send + Sync + 'static,
    ) -> Self {
        Self {
            plain: Mutex::new(Pair {
                identity: client.clone(),
                decoding: client,
                opened: SleepAwareInstant::now(),
            }),
            journaled: Mutex::default(),
            builder: Box::new(builder),
        }
    }

    /// The settings that every client of these pools is built with.
    pub(super) fn builder(&self) -> reqwest::ClientBuilder {
        (self.builder)()
    }

    /// The client for one request, to be sent now: a later request asks again.
    pub(super) fn client(&self, decoding: bool, journaled: bool) -> reqwest::Client {
        let pair = if journaled {
            let mut pools = self
                .journaled
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if !pools.as_ref().is_some_and(Pair::usable) {
                *pools = None;
            }
            pools
                .get_or_insert_with(|| Pair::open(&self.builder))
                .clone()
        } else {
            let mut pair = self.plain.lock().unwrap_or_else(PoisonError::into_inner);
            if !pair.usable() {
                *pair = Pair::open(&self.builder);
            }
            pair.clone()
        };
        if decoding {
            pair.decoding
        } else {
            pair.identity
        }
    }

    #[cfg(test)]
    pub(super) fn journaled_opened(&self) -> bool {
        let pools = self
            .journaled
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        pools.is_some()
    }
}

impl Pair {
    fn open(builder: &dyn Fn() -> reqwest::ClientBuilder) -> Self {
        Self {
            identity: build(builder(), false),
            decoding: build(builder(), true),
            opened: SleepAwareInstant::now(),
        }
    }

    fn usable(&self) -> bool {
        self.opened.slept() < SLEPT_TOO_LONG
    }
}

fn build(builder: reqwest::ClientBuilder, decode: bool) -> reqwest::Client {
    crate::tls::install_crypto_provider();
    builder
        .gzip(decode)
        .deflate(decode)
        .brotli(decode)
        .zstd(decode)
        .build()
        .expect("the provider HTTP client configuration is valid")
}
