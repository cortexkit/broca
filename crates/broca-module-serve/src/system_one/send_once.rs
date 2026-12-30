//! The one way a decision model is asked. Each client builds its own request and reads its own
//! answer; what decides whether a request may leave, how long its answer may take, and whether a
//! failed one may have cost money is the same for all of them and lives here.

use std::time::Duration;

use broca_provider::ProviderHttpClient;
use reqwest::header::HeaderMap;

use super::ProviderReply;

/// What a client calls a connect that ran out of its own time, before the whole answer did.
pub(super) const TIMED_OUT: &str = "the request timed out";
/// What every client calls a failure that may have come after the request left.
pub(super) const FAILED: &str = "the request failed in transport";

/// A whole answer, whatever its status.
pub(super) struct Answer {
    pub status: u16,
    pub retry_after_ms: Option<u64>,
    pub body: Vec<u8>,
}

/// Sends one client's requests, each of them once.
pub(super) struct Sender<'a> {
    pub http: &'a ProviderHttpClient,
    /// How long the whole answer may take, its body included.
    pub limit: Duration,
    /// Reads the wait that the provider asks for, as soon as the answer's headers are here.
    pub retry_after: fn(&HeaderMap) -> Option<u64>,
    /// How this client words a timeout other than `limit`: [`TIMED_OUT`] or [`FAILED`].
    pub timed_out: &'static str,
}

impl Sender<'_> {
    fn client(&self) -> reqwest::Client {
        self.http.without_response_decoding()
    }

    /// Begins the request to `url`, to be built by the client and sent by [`Self::send_once`].
    pub(super) fn post(&self, url: url::Url) -> reqwest::RequestBuilder {
        self.client().post(url)
    }

    /// Sends `request` if the check allows it now, and reads the whole answer. Without one, the
    /// reply says whether nothing left this computer ([`ProviderReply::Withheld`],
    /// [`ProviderReply::Unconnected`]) or whether that is unknown ([`ProviderReply::Transport`]),
    /// so that the call may have cost money.
    ///
    /// reqwest's own error text never reaches a reply: it names the URL, which can hold an
    /// account id. Only the kind of failure is kept, or what this computer's proxy did.
    pub(super) async fn send_once(
        &self,
        request: reqwest::Result<reqwest::Request>,
    ) -> Result<Answer, Box<ProviderReply>> {
        // Reading the credential may have waited, so the model list and the lease of a routed
        // account are asked about here, and nothing is awaited between a yes and the send.
        if let Err(error) = self.http.ask_send_check().await {
            return Err(Box::new(ProviderReply::Withheld(error.message)));
        }
        let attempt = async {
            let response = self.client().execute(request?).await?;
            Ok::<_, reqwest::Error>(Answer {
                status: response.status().as_u16(),
                retry_after_ms: (self.retry_after)(response.headers()),
                body: Vec::from(response.bytes().await?),
            })
        };
        let failure = match tokio::time::timeout(self.limit, attempt).await {
            Ok(Ok(answer)) => return Ok(answer),
            Err(_) => {
                ProviderReply::Transport(format!("no reply within {} ms", self.limit.as_millis()))
            }
            // A connect error comes from the connector, before any request byte is written.
            // A connect that timed out stays a transport failure, like every timeout.
            Ok(Err(error)) if error.is_connect() && !error.is_timeout() => {
                ProviderReply::Unconnected(broca_provider::proxy::why_unconnected(&error))
            }
            Ok(Err(error)) if error.is_timeout() => ProviderReply::Transport(self.timed_out.into()),
            Ok(Err(_)) => ProviderReply::Transport(FAILED.into()),
        };
        Err(Box::new(failure))
    }
}
