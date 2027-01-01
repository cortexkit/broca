use std::time::Duration;

use broca_catalog::runtime::CreditPriceInput;
use broca_diagnostics::JobKind;
use broca_subc::ConnError;
use fusiform_protocol::TOOL_PLAN_PRICES;
use tokio::time::{timeout_at, Instant};

use super::{
    read_reply, CatalogPoller, PollError, PollRouteHandle, ReadError, CODE_CATALOG_WITHDRAWN,
    SMALL_REPLY_BYTES,
};

const PRICE_READ_LIMIT: Duration = Duration::from_secs(1);
// Leave time to check trust after taking the writer lock and before replacing the catalog.
const INSTALL_RESERVE: Duration = Duration::from_secs(2);

impl CatalogPoller {
    /// Read the timeline once on the route that supplied the ordinary list. The list can be
    /// installed without credit prices, but not after a withdrawal or a change of trust period.
    pub(super) async fn read_plan_credit_prices(
        &self,
        handle: &PollRouteHandle,
        expected_trust_id: &str,
        pass_deadline: Instant,
    ) -> Result<Option<CreditPriceInput>, ReadError> {
        let now = Instant::now();
        let allowance = (pass_deadline.saturating_duration_since(now))
            .saturating_sub(INSTALL_RESERVE)
            .min(PRICE_READ_LIMIT);
        if allowance.is_zero() {
            return Ok(None);
        }
        let deadline = now + allowance;
        // The provider filter scopes subscriptions, not the credit rules. The reply includes
        // the whole credit timeline, including other providers and future starts.
        let args = serde_json::json!({"provider_id": "anthropic"});
        let reply = match timeout_at(deadline, self.route.call(handle, TOOL_PLAN_PRICES, &args))
            .await
        {
            Ok(Ok(reply)) => reply,
            Ok(Err(ConnError::Rejected(message))) if message.code() == CODE_CATALOG_WITHDRAWN => {
                return Err(PollError::Withdrawn.into());
            }
            _ => return Ok(None),
        };
        // The pass deadline still bounds the decode. The price deadline only limits what we
        // can do with a successful reply: a withdrawal or trust change still discards the pass.
        let decoded = if reply.len() <= SMALL_REPLY_BYTES {
            decode_plan_reply(&reply, expected_trust_id)
        } else {
            let expected_trust_id = expected_trust_id.to_owned();
            let Ok(decoded) = self
                .on_list_thread(JobKind::Projection, move || {
                    decode_plan_reply(&reply, &expected_trust_id)
                })
                .await
            else {
                return Ok(None);
            };
            decoded
        };
        match decoded {
            Err(error @ (ReadError::Changed(_) | ReadError::Failed(PollError::Withdrawn))) => {
                Err(error)
            }
            Ok(prices) if Instant::now() < deadline => Ok(prices),
            _ => Ok(None),
        }
    }
}

fn decode_plan_reply(
    reply: &[u8],
    expected_trust_id: &str,
) -> Result<Option<CreditPriceInput>, ReadError> {
    read_reply(reply, TOOL_PLAN_PRICES, |body| {
        if body.string("code").as_deref() == Some(CODE_CATALOG_WITHDRAWN) {
            return Err(PollError::Withdrawn.into());
        }
        let Some(trust_id) = body.string("trust_id").filter(|id| !id.is_empty()) else {
            return Ok(None);
        };
        if trust_id != expected_trust_id {
            return Err(ReadError::Changed(
                "plan.prices trust id differs from the ordinary pages".into(),
            ));
        }
        if body.is_error || body.members.contains_key("code") {
            return Ok(None);
        }
        Ok(body
            .members
            .get("credit_billing")
            .and_then(|entries| CreditPriceInput::from_credit_billing(trust_id, entries.get())))
    })
}
